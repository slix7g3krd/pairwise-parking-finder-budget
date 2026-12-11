"""车库找车记录管线：把一次“停车 + 拍照记位置”可靠地存下来、找回来。

对外仍保留题目约定的三个接口：

* :func:`prepare` —— 批次预处理 / 初始化（可传入配置或预置记录）；
* :func:`process` —— 批量处理，逐条返回结果，输出与输入等长、顺序对齐；
* :func:`reset` —— 清空管线状态，保证测试与重复运行之间隔离。

五个业务故障在本模块中的修复位置：

1. **停在 B2、应用显示 B1（楼层映射差一）**
   楼层一律先归一化成规范编码（``B1``/``B2``/``F1``…）。地库信标常见的
   是“从 0 开始的层索引”，:func:`parse_floor` 对零基索引显式做
   ``index + 1``（索引 1 → ``B2``，而不是 ``B1``）；用户明确填写的
   楼层、二维码前缀、气压高度等多源信号按置信度合并，冲突会给出告警，
   不再用一张容易写错下标的映射表直接显示。

2. **地库没信号，应用一直转圈**
   整条管线纯标准库、纯本地计算，:class:`ParkingFinder` 的找车流程先读
   本地不可变记录并立即返回（``source="local_record"``）。可选的在线
   刷新通过 :func:`_bounded_call` 加超时上限，超时或失败只附加
   ``online_status``，绝不阻塞主结果、绝不抛异常把界面留在转圈状态。

3. **停了三小时，记录里的车位号变成另一辆车的**
   每次停车捕获都生成带稳定 ``record_id`` 的不可变记录，位置是捕获时刻
   的快照；:meth:`ParkingStore.put_record` 对已存在的 id 只返回原记录、
   永不覆盖。外部车位占用流写的是独立的 ``occupancy.json`` 占用表，
   与“我的停车记录”分离；查询按 ``vehicle_id`` 隔离，别的车的占用变化
   不可能改写本车记录。

4. **同一层有两个 B2 入口，只存了楼层**
   位置身份是完整元组 ``(商场, 楼层, 入口, 分区, 车位)``。
   :func:`normalize_entrance` 把各种入口写法（``东入口``/``东门``/
   ``A入口``/``1号入口``/``EAST``/二维码里的 ``B2-A``）归一化成稳定
   ``entrance_id`` 并保留展示文案；入口缺失时记录标记为不完整并告警，
   不会再把“只有楼层”当成完整位置。

5. **拍照三个月后打不开**
   照片在捕获时就把字节复制进持久数据目录的内容寻址仓库
   （``photos/<sha256>.<ext>``），按魔数识别真实格式、写前校验、
   原子落盘，并在读取时重算 SHA-256 校验。引用的是应用私有持久目录里
   的稳定文件，不是系统缓存路径或会过期的云端签名 URL；源临时文件随后
   被清理也不影响打开。损坏或丢失会抛出明确的
   :class:`PhotoIntegrityError` / :class:`PhotoNotFound`。

默认数据目录是仓库根下的 ``.parking_data/``（可用环境变量
``PARKING_FINDER_DATA_DIR`` 或 ``process(..., options={"data_dir": ...})``
覆盖；传 ``data_dir=None`` 表示纯内存模式）。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import threading
import time
import unicodedata
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

__all__ = [
    "prepare",
    "process",
    "reset",
    "ParkingFinder",
    "ParkingStore",
    "PhotoStore",
    "PhotoNotFound",
    "PhotoIntegrityError",
    "parse_floor",
    "resolve_floor",
    "normalize_entrance",
    "parse_spot",
    "build_guide",
    "capture_location",
    "find_my_car",
    "open_photo",
    "read_photo",
    "default_data_dir",
]

SCHEMA_VERSION = "parking-record/1"
DEFAULT_TIMEOUT_SECONDS = 1.0

# ---------------------------------------------------------------------------
# 输入字段别名：真实 App / 测试数据里同一概念常有多种键名，统一兼容。
# ---------------------------------------------------------------------------

_MALL_KEYS = ("mall_id", "mall", "mall_name", "plaza", "parking_lot", "garage", "商场", "车库名称", "停车场")
_VEHICLE_KEYS = ("vehicle_id", "vehicle", "plate", "plate_number", "car_plate", "license_plate", "车牌", "车牌号", "车辆")
_RECORD_ID_KEYS = ("record_id", "parking_id", "capture_id", "id", "记录id", "记录编号")
_FLOOR_KEYS = ("floor", "floor_code", "floor_label", "floor_name", "floor_text", "楼层", "层")
_FLOOR_INDEX_KEYS = ("floor_index", "level_index", "floor_level_index", "beacon_level", "zero_based_floor", "层索引")
_BAROMETER_FLOOR_KEYS = ("barometer_floor", "气压楼层")
_ALTITUDE_KEYS = ("altitude_m", "altitude", "海拔")
_REF_ALTITUDE_KEYS = ("reference_altitude_m", "reference_altitude", "基准海拔")
_FLOOR_HEIGHT_KEYS = ("floor_height_m", "floor_height", "层高")
_FLOOR_HINT_KEYS = ("floor_type", "floor_basis", "floor_kind", "楼层类型")
_FLOOR_SOURCE_KEYS = ("floor_source", "floor_signal_source", "楼层来源")
_ENTRANCE_KEYS = (
    "entrance",
    "entrance_id",
    "entrance_code",
    "entry",
    "entry_id",
    "entry_code",
    "gate",
    "gate_id",
    "入口",
    "入口编号",
    "入口名称",
    "出入口",
    "大门",
)
_ZONE_KEYS = ("zone", "zone_id", "area", "region", "section", "block", "区域", "分区", "区", "片区")
_SPOT_KEYS = (
    "spot",
    "spot_code",
    "spot_number",
    "space",
    "space_number",
    "parking_spot",
    "slot",
    "slot_number",
    "车位",
    "车位号",
    "停车位",
    "车位编号",
)
_TIME_KEYS = ("captured_at", "parked_at", "capture_time", "created_at", "timestamp", "ts", "停车时间", "时间")
_PHOTO_KEYS = ("photo", "photo_data", "photo_bytes", "image", "image_data", "picture", "照片", "图片")
_PHOTO_PATH_KEYS = ("photo_path", "image_path", "photo_uri", "photo_file", "照片路径")
_MIME_KEYS = ("mime", "mime_type", "content_type", "format", "图片格式")
_CODE_KEYS = ("qr_code", "qr", "beacon_code", "location_code", "zone_code", "二维码", "信标码")

_RECORD_OPS = {"record", "capture", "save", "park", "add", "create", "记录", "停车记录", "拍照记位置"}
_FIND_OPS = {"find", "locate", "query", "search", "where", "get", "find_car", "找车", "查询", "定位"}
_PHOTO_OPS = {"photo", "open_photo", "read_photo", "open", "image", "照片", "打开照片"}
_SYNC_OPS = {"sync", "sync_occupancy", "feed", "update_occupancy", "同步", "占用同步"}
_LIST_OPS = {"list", "records", "history", "list_records", "列表", "历史"}

_CN_DIGITS = {"零": 0, "〇": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}


class PhotoNotFound(FileNotFoundError):
    """照片在持久仓库中不存在（记录还在、照片文件已丢失）。"""


class PhotoIntegrityError(ValueError):
    """照片字节与记录的 SHA-256 不一致，文件损坏或被替换。"""


# ---------------------------------------------------------------------------
# 通用小工具
# ---------------------------------------------------------------------------


def _first_present(item: dict, keys: Iterable[str]) -> Any:
    """按别名顺序取第一个“有值”的字段；兼容嵌套在 location/parking 里的载荷。"""
    if not isinstance(item, dict):
        return None
    for key in keys:
        if key in item and item[key] is not None and item[key] != "":
            return item[key]
    for nested_key in ("location", "position", "parking", "parking_record", "data"):
        nested = item.get(nested_key)
        if isinstance(nested, dict):
            for key in keys:
                if key in nested and nested[key] is not None and nested[key] != "":
                    return nested[key]
    return None


def _cn_number(text: str) -> int | None:
    """把简单中文数字（一..十、十一..十九、二十）转成 int。"""
    text = text.strip()
    if not text:
        return None
    if text.isdigit():
        return int(text)
    if text == "十":
        return 10
    if "十" in text:
        left, _, right = text.partition("十")
        tens = _CN_DIGITS.get(left, 1 if left == "" else None)
        ones = _CN_DIGITS.get(right, 0 if right == "" else None)
        if tens is None or ones is None:
            return None
        return tens * 10 + ones
    total = 0
    for ch in text:
        if ch not in _CN_DIGITS:
            return None
        total = total * 10 + _CN_DIGITS[ch]
    return total


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_time(value: Any) -> tuple[str | None, float | None]:
    """把 epoch 秒/毫秒、datetime、ISO 字符串统一成 (ISO8601 UTC, epoch 秒)。"""
    if value is None or value == "":
        return None, None
    if isinstance(value, bool):
        return None, None
    if isinstance(value, (int, float)):
        number = float(value)
        if number > 10_000_000_000:  # 毫秒时间戳
            number /= 1000.0
        try:
            dt = datetime.fromtimestamp(number, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return str(value), None
        return dt.isoformat(), dt.timestamp()
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat(), dt.timestamp()
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return None, None
    if text.isdigit():
        return _normalize_time(int(text))
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text, None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt = dt.astimezone(timezone.utc)
    return dt.isoformat(), dt.timestamp()


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}")
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass


def _atomic_write_json(path: Path, obj: Any) -> None:
    _atomic_write_bytes(path, (json.dumps(obj, ensure_ascii=False, indent=2, default=str) + "\n").encode("utf-8"))


def _bounded_call(fn: Callable[..., Any], timeout: float, *args: Any, **kwargs: Any) -> dict[str, Any]:
    """在线调用加硬超时：超时返回 reason=timeout，调用线程设为守护线程不拖住进程。"""
    box: dict[str, Any] = {}

    def _runner() -> None:
        try:
            box["value"] = fn(*args, **kwargs)
        except Exception as exc:  # 在线刷新失败不应影响本地找车
            box["error"] = f"{type(exc).__name__}: {exc}"

    thread = threading.Thread(target=_runner, daemon=True)
    started = time.perf_counter()
    thread.start()
    thread.join(max(0.01, float(timeout)))
    elapsed = time.perf_counter() - started
    if thread.is_alive():
        return {"ok": False, "reason": "timeout", "elapsed_ms": round(elapsed * 1000, 2)}
    if "error" in box:
        return {"ok": False, "reason": "error", "error": box["error"], "elapsed_ms": round(elapsed * 1000, 2)}
    return {"ok": True, "value": box.get("value"), "elapsed_ms": round(elapsed * 1000, 2)}


# ---------------------------------------------------------------------------
# 楼层归一化（修复 B2 -> B1 的差一错误）
# ---------------------------------------------------------------------------


def _floor_from_signed_level(level: int) -> dict[str, Any]:
    """带符号层号 -> 规范楼层：Bn 为地下 n 层（level=-n），Fn 为地上 n 层。"""
    if level < 0:
        n = -level
        return {"code": f"B{n}", "kind": "basement", "level": level, "index0": n - 1}
    if level == 0:
        return {"code": "G", "kind": "ground", "level": 0, "index0": None}
    return {"code": f"F{level}", "kind": "upper", "level": level, "index0": None}


def _basement_from_zero_based_index(index: int) -> dict[str, Any]:
    """信标/二维码常用零基地下层索引：0=B1，1=B2（旧实现把 1 直接显示成 B1）。"""
    if index < 0:
        raise ValueError(f"零基楼层索引不能为负: {index}")
    return _floor_from_signed_level(-(index + 1))


def parse_floor(value: Any, *, zero_based: bool = False, basement: bool = False) -> dict[str, Any] | None:
    """把各种楼层写法解析成规范结构。

    Args:
        value: ``"B2"``、``"B2层"``、``"负二层"``、``"地下2层"``、``-2``、
            ``2`` 等；裸整数的含义由 ``zero_based`` / ``basement`` 决定。
        zero_based: 输入是从 0 开始的地下层索引（1 => B2）。
        basement: 裸正整数按“地下第 n 层”解释（2 => B2，即一基）。
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = int(value)
        if number < 0:
            return _floor_from_signed_level(number)
        if zero_based:
            return _basement_from_zero_based_index(number)
        if basement:
            return _floor_from_signed_level(-number)
        return _floor_from_signed_level(number)

    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return None
    upper = text.upper()

    # 中文：负二层 / 地下二层 / 二层（在车库语境由调用方 hints 补充）
    cn_match = re.fullmatch(r"(?:地下|负)?\s*([一二两三四五六七八九十]+)\s*层?", text)
    if cn_match:
        number = _cn_number(cn_match.group(1))
        if number is not None:
            is_basement = ("地下" in text) or ("负" in text) or basement or zero_based
            if zero_based:
                return _basement_from_zero_based_index(number)
            return _floor_from_signed_level(-number if is_basement else number)

    # 显式 B 前缀：B2 / B-2 / B 2层
    match = re.search(r"B\s*-?\s*(\d+)", upper)
    if match:
        return _floor_from_signed_level(-int(match.group(1)))

    # F/L 前缀：F2 / L2（地上）
    match = re.search(r"[FL]\s*(\d+)", upper)
    if match:
        return _floor_from_signed_level(int(match.group(1)))

    # 中文前缀“负 / 地下” + 阿拉伯数字
    match = re.search(r"(?:地下|负)\s*(\d+)", text)
    if match:
        return _floor_from_signed_level(-int(match.group(1)))

    # 带符号阿拉伯数字：-2
    match = re.fullmatch(r"(-\d+)\s*(?:层|楼)?", text)
    if match:
        return _floor_from_signed_level(int(match.group(1)))

    # 裸阿拉伯数字
    match = re.fullmatch(r"(\d+)\s*(?:层|楼)?", text)
    if match:
        number = int(match.group(1))
        if zero_based:
            return _basement_from_zero_based_index(number)
        if basement:
            return _floor_from_signed_level(-number)
        return _floor_from_signed_level(number)

    return None


def _split_floor_prefix(text: str) -> tuple[dict[str, Any] | None, str]:
    """从 ``B2-东入口`` / ``地下2层A口`` 这类组合码里拆出楼层前缀。"""
    if not text:
        return None, text
    normalized = unicodedata.normalize("NFKC", str(text)).strip()
    match = re.match(r"^\s*(B\s*-?\s*\d+)\s*层?[\s\-_·:：,，]*(.*)$", normalized, flags=re.IGNORECASE)
    if match:
        floor = parse_floor(match.group(1))
        return floor, match.group(2).strip()
    match = re.match(r"^\s*(?:地下|负)\s*([0-9]+|[一二两三四五六七八九十]+)\s*层?[\s\-_·:：,，]*(.*)$", normalized)
    if match:
        token = match.group(1)
        number = int(token) if token.isdigit() else _cn_number(token)
        if number is not None:
            return _floor_from_signed_level(-number), match.group(2).strip()
    return None, normalized


def resolve_floor(item: dict[str, Any]) -> dict[str, Any]:
    """合并一条停车观测里的所有楼层信号，返回置信度最高的规范楼层。"""
    warnings: list[str] = []
    candidates: list[dict[str, Any]] = []

    hint_text = str(_first_present(item, _FLOOR_HINT_KEYS) or "").lower()
    basement_hint = any(word in hint_text for word in ("basement", "underground", "b1", "b2", "地下", "负", "车库"))
    zero_hint = "zero" in hint_text or "index0" in hint_text or "零基" in hint_text

    explicit = _first_present(item, _FLOOR_KEYS)
    if explicit is not None:
        parsed = parse_floor(explicit, basement=basement_hint, zero_based=zero_hint)
        if parsed:
            source = str(_first_present(item, _FLOOR_SOURCE_KEYS) or "user_input")
            confidence = 0.99 if source in ("user_confirmed", "manual", "用户确认", "用户选择") else 0.95
            candidates.append({**parsed, "source": source, "confidence": confidence, "raw": str(explicit)})
        else:
            warnings.append(f"FLOOR_UNPARSEABLE: 无法识别楼层值 {explicit!r}")

    index_value = _first_present(item, _FLOOR_INDEX_KEYS)
    if index_value is not None:
        try:
            parsed = _basement_from_zero_based_index(int(index_value))
            source = str(_first_present(item, _FLOOR_SOURCE_KEYS) or "beacon")
            candidates.append({**parsed, "source": source, "confidence": 0.82, "raw": f"index={index_value}"})
        except (TypeError, ValueError):
            warnings.append(f"FLOOR_INDEX_INVALID: 非法零基楼层索引 {index_value!r}")

    baro = _first_present(item, _BAROMETER_FLOOR_KEYS)
    if baro is not None:
        parsed = parse_floor(baro, basement=True)
        if parsed:
            candidates.append({**parsed, "source": "barometer", "confidence": 0.6, "raw": str(baro)})

    altitude = _first_present(item, _ALTITUDE_KEYS)
    ref_alt = _first_present(item, _REF_ALTITUDE_KEYS)
    height = _first_present(item, _FLOOR_HEIGHT_KEYS)
    if altitude is not None and ref_alt is not None and height:
        try:
            level = round((float(altitude) - float(ref_alt)) / float(height))
            parsed = _floor_from_signed_level(level)
            candidates.append({**parsed, "source": "barometer_altitude", "confidence": 0.5, "raw": f"alt={altitude}"})
        except (TypeError, ValueError, ZeroDivisionError):
            pass

    # 二维码 / 信标组合码里可能自带楼层前缀
    for code_key in _CODE_KEYS:
        code_value = item.get(code_key) if isinstance(item, dict) else None
        if isinstance(code_value, str):
            floor_part, _ = _split_floor_prefix(code_value)
            if floor_part:
                candidates.append({**floor_part, "source": "qr_code", "confidence": 0.88, "raw": code_value})
                break

    if not candidates:
        warnings.append("FLOOR_MISSING: 记录中没有任何可用楼层信号")
        return {"ok": False, "code": None, "kind": None, "level": None, "source": None,
                "confidence": 0.0, "warnings": warnings, "candidates": []}

    candidates.sort(key=lambda c: c["confidence"], reverse=True)
    chosen = dict(candidates[0])
    distinct = {c["code"] for c in candidates}
    if len(distinct) > 1:
        # 多源不一致（典型：用户确认 B2、信标零基索引误报 B1）必须留痕，
        # 但仍按置信度/优先级取权威值，而不是让任一信号直接决定显示。
        warnings.append(
            f"FLOOR_SIGNAL_CONFLICT: 楼层信号不一致，采用最高置信度 {chosen['code']}"
            f"（{chosen['source']}），候选={sorted(distinct)}"
        )
    chosen["ok"] = True
    chosen["warnings"] = warnings
    return chosen


# ---------------------------------------------------------------------------
# 入口 / 车位归一化（修复“两个 B2 入口只存楼层”）
# ---------------------------------------------------------------------------

_CARDINAL_ENTRANCES = {
    "东": ("EAST", "东入口"),
    "EAST": ("EAST", "东入口"),
    "EASTGATE": ("EAST", "东入口"),
    "西": ("WEST", "西入口"),
    "WEST": ("WEST", "西入口"),
    "南": ("SOUTH", "南入口"),
    "SOUTH": ("SOUTH", "南入口"),
    "北": ("NORTH", "北入口"),
    "NORTH": ("NORTH", "北入口"),
}


def normalize_entrance(value: Any) -> dict[str, Any] | None:
    """归一化入口写法，返回 ``entrance``(保留用户写法的规范化文本)、
    ``entrance_id``(稳定机器键)、``entrance_label``(中文展示名)。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        text = str(int(value))
    else:
        text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return None

    floor_hint, rest = _split_floor_prefix(text)
    target = rest if rest else text
    compact = re.sub(r"[\s\-_/·:：,，、]+", "", target).upper()

    for token, (eid, label) in _CARDINAL_ENTRANCES.items():
        if token in compact or token in target:
            return {"entrance": target.strip(), "entrance_id": eid,
                    "entrance_label": label, "floor_hint": floor_hint}

    # 1号入口 / 二号门 / 3 口
    numbered = re.search(r"([0-9]+|[一二两三四五六七八九十]+)", target)
    has_entry_word = bool(re.search(r"入口|出入口|大门|门|口|ENTRANCE|ENTRY|GATE", target, flags=re.IGNORECASE))
    if numbered and (has_entry_word or re.fullmatch(r"[0-9一二两三四五六七八九十]+", compact)):
        raw_num = numbered.group(1)
        number = int(raw_num) if raw_num.isdigit() else _cn_number(raw_num)
        if number is not None:
            return {"entrance": target.strip(), "entrance_id": str(number),
                    "entrance_label": f"{number}号入口", "floor_hint": floor_hint}

    # A入口 / 入口A / Entrance A / A 口
    letter = re.search(r"(?:ENTRANCE|ENTRY|GATE)?\s*([A-Z])\s*(?:入口|出入口|大门|门|口)?", compact)
    if letter and re.search(r"[A-Z]", compact):
        # 形如 E1 / E-2 的编号入口优先整体保留
        code_match = re.fullmatch(r"E?([A-Z]?\d+|[A-Z])", compact)
        eid = code_match.group(1) if code_match else letter.group(1)
        return {"entrance": target.strip(), "entrance_id": eid,
                "entrance_label": f"{eid}入口", "floor_hint": floor_hint}

    stable_id = re.sub(r"[^A-Z0-9一-鿿]+", "", compact) or hashlib.sha1(target.encode("utf-8")).hexdigest()[:8]
    return {"entrance": target.strip(), "entrance_id": stable_id,
            "entrance_label": target.strip(), "floor_hint": floor_hint}


def parse_spot(value: Any, zone_hint: str | None = None) -> dict[str, Any] | None:
    """解析车位号，顺带从 ``C-128`` / ``C区128`` 这类写法里拆出分区。"""
    if value is None or isinstance(value, bool):
        return None
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return None
    zone = zone_hint.strip().upper() if isinstance(zone_hint, str) and zone_hint.strip() else None
    number = None
    match = re.fullmatch(r"([A-Za-z])\s*[-_·]?\s*(?:区)?\s*0*([0-9]{1,6})", text)
    if match:
        zone = zone or match.group(1).upper()
        number = str(int(match.group(2)))
    elif re.fullmatch(r"0*[0-9]{1,6}", text):
        number = str(int(text))
    spot_id = re.sub(r"[^A-Z0-9]", "", text.upper())
    return {"spot": text, "spot_id": spot_id, "zone": zone, "spot_number": number}


def build_guide(record: dict[str, Any]) -> str:
    """把完整位置元组拼成一句可照着找车的中文指引。"""
    head = record.get("mall_name") or record.get("mall_id") or "地下车库"
    segments: list[str] = []
    if record.get("floor"):
        segments.append(f"{record['floor']}层")
    if record.get("entrance_label"):
        segments.append(str(record["entrance_label"]))
    if record.get("zone"):
        zone = str(record["zone"])
        segments.append(zone if zone.endswith("区") else f"{zone}区")
    if record.get("spot"):
        segments.append(f"车位 {record['spot']}")
    location = " · ".join(segments)
    guide = f"{head}：你的车停在 {location}。" if segments else f"{head}：位置信息不完整，请回到 App 补充楼层/入口/车位。"
    missing = record.get("missing") or []
    if missing:
        guide += "（仍缺：" + "、".join(missing) + "）"
    return guide


# ---------------------------------------------------------------------------
# 持久化照片仓库（修复照片三个月后打不开）
# ---------------------------------------------------------------------------

_IMAGE_SIGNATURES: tuple[tuple[bytes, str, str], ...] = (
    (b"\xff\xd8\xff", "image/jpeg", "jpg"),
    (b"\x89PNG\r\n\x1a\n", "image/png", "png"),
    (b"GIF87a", "image/gif", "gif"),
    (b"GIF89a", "image/gif", "gif"),
    (b"BM", "image/bmp", "bmp"),
    (b"II*\x00", "image/tiff", "tiff"),
    (b"MM\x00*", "image/tiff", "tiff"),
)
_MIME_EXT = {"image/jpeg": "jpg", "image/jpg": "jpg", "image/png": "png", "image/gif": "gif",
             "image/webp": "webp", "image/bmp": "bmp", "image/heic": "heic", "image/avif": "avif",
             "image/tiff": "tiff"}


def sniff_image(data: bytes) -> tuple[str | None, str | None]:
    for signature, mime, ext in _IMAGE_SIGNATURES:
        if data.startswith(signature):
            return mime, ext
    if data.startswith(b"RIFF") and len(data) >= 12 and data[8:12] == b"WEBP":
        return "image/webp", "webp"
    if len(data) >= 12 and data[4:8] == b"ftyp":
        brand = data[8:12]
        if brand in (b"heic", b"heix", b"hevc", b"hevx", b"hevs", b"mif1", b"msf1"):
            return "image/heic", "heic"
        if brand == b"avif":
            return "image/avif", "avif"
    return None, None


class PhotoStore:
    """内容寻址的持久照片仓库。

    ``root`` 为 None 时退化为进程内字典（测试 / 纯内存管线使用）；
    给定目录时字节落盘到 ``root/photos/<sha256>.<ext>``，索引写
    ``root/photos/photos.json``。
    """

    def __init__(self, root: Path | str | None = None):
        self.root = Path(root) if root else None
        self.photos_dir = self.root / "photos" if self.root else None
        self._index: dict[str, dict[str, Any]] = {}
        self._blobs: dict[str, bytes] = {}
        self._lock = threading.RLock()
        if self.photos_dir is not None:
            self.photos_dir.mkdir(parents=True, exist_ok=True)
            index_path = self.photos_dir / "photos.json"
            if index_path.exists():
                try:
                    loaded = json.loads(index_path.read_text(encoding="utf-8"))
                    if isinstance(loaded, dict):
                        self._index = loaded
                except (json.JSONDecodeError, OSError):
                    # 索引损坏不影响按内容寻址的照片本身，重建索引即可。
                    self._index = {}

    def _flush_index(self) -> None:
        if self.photos_dir is None:
            return
        _atomic_write_json(self.photos_dir / "photos.json", self._index)

    @staticmethod
    def decode_value(value: Any) -> tuple[bytes, str | None, str | None]:
        """把 bytes / data-URI / base64 字符串 / 已有路径 / 字典统一成 (字节, mime, filename)。"""
        mime = None
        filename = None
        if isinstance(value, dict):
            mime = value.get("mime") or value.get("content_type")
            filename = value.get("filename") or value.get("name")
            if "data" in value and value["data"] is not None:
                raw, m, f = PhotoStore.decode_value(value["data"])
                return raw, mime or m, filename or f
            if value.get("base64"):
                raw = base64.b64decode(str(value["base64"]), validate=False)
                return raw, mime, filename
            path = value.get("path") or value.get("photo_path") or value.get("uri")
            if path:
                return PhotoStore.decode_value(Path(path))
            raise ValueError("照片字典缺少 data/base64/path")
        if isinstance(value, Path):
            path = value
            if not path.exists():
                raise PhotoNotFound(f"照片源文件不存在: {path}")
            return path.read_bytes(), None, path.name
        if isinstance(value, (bytes, bytearray, memoryview)):
            return bytes(value), mime, filename
        if isinstance(value, str):
            text = value
            if text.startswith("data:"):
                header, _, payload = text.partition(",")
                mime_match = re.search(r"data:([^;]+)", header)
                mime = mime_match.group(1) if mime_match else None
                raw = base64.b64decode(payload + "=" * (-len(payload) % 4))
                return raw, mime, filename
            candidate = Path(text)
            if len(text) < 4096 and candidate.exists() and candidate.is_file():
                return candidate.read_bytes(), None, candidate.name
            try:
                raw = base64.b64decode(text, validate=True)
                return raw, mime, filename
            except ValueError:
                raise ValueError("无法识别的照片输入：既不是存在的路径，也不是合法 base64/data-URI")
        raise TypeError(f"不支持的照片数据类型: {type(value).__name__}")

    def save(self, data: bytes, *, mime: str | None = None, ext: str | None = None,
             filename: str | None = None, captured_at: str | None = None) -> dict[str, Any]:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("PhotoStore.save 需要字节数据")
        data = bytes(data)
        if not data:
            raise ValueError("照片字节为空，拒绝写入")
        with self._lock:
            sniff_mime, sniff_ext = sniff_image(data)
            final_mime = sniff_mime or mime or "application/octet-stream"
            final_ext = sniff_ext or ext or (_MIME_EXT.get(str(mime or "").lower(), None))
            if not final_ext and filename and "." in filename:
                final_ext = filename.rsplit(".", 1)[-1].lower()
            if not final_ext:
                final_ext = "img"
            digest = _sha256_hex(data)
            photo_id = digest
            ref = {
                "photo_id": photo_id,
                "sha256": digest,
                "mime": final_mime,
                "ext": final_ext,
                "size": len(data),
                "filename": filename,
                "saved_at": _iso_now(),
                "captured_at": captured_at,
                "storage": "durable" if self.photos_dir is not None else "memory",
            }
            if self.photos_dir is not None:
                file_name = f"{digest}.{final_ext}"
                target = self.photos_dir / file_name
                ref["file"] = file_name
                ref["path"] = str(target)
                if not target.exists():
                    _atomic_write_bytes(target, data)
                self._index[photo_id] = ref
                self._flush_index()
            else:
                self._blobs[photo_id] = data
                self._index[photo_id] = ref
            return dict(ref)

    def save_value(self, value: Any, *, mime: str | None = None, filename: str | None = None,
                   captured_at: str | None = None) -> dict[str, Any]:
        data, detected_mime, detected_name = self.decode_value(value)
        return self.save(data, mime=mime or detected_mime, filename=filename or detected_name,
                         captured_at=captured_at)

    def get_ref(self, photo_id: str) -> dict[str, Any]:
        with self._lock:
            ref = self._index.get(photo_id)
            if ref is None and self.photos_dir is not None:
                # 索引丢失但文件按内容寻址仍可能在：按 sha 前缀/全名找一次。
                matches = list(self.photos_dir.glob(f"{photo_id}.*"))
                if len(matches) == 1:
                    path = matches[0]
                    ref = {"photo_id": photo_id, "sha256": photo_id, "path": str(path),
                           "file": path.name, "storage": "durable"}
                    self._index[photo_id] = ref
                    self._flush_index()
            if ref is None:
                raise PhotoNotFound(f"照片不存在: {photo_id}")
            return dict(ref)

    def path_for(self, photo_id: str) -> Path | None:
        ref = self.get_ref(photo_id)
        if self.photos_dir is not None and ref.get("file"):
            return self.photos_dir / ref["file"]
        if ref.get("path"):
            return Path(ref["path"])
        return None

    def read(self, photo_id: str, *, verify_checksum: bool = True) -> bytes:
        with self._lock:
            ref = self.get_ref(photo_id)
            data: bytes | None = None
            if photo_id in self._blobs:
                data = self._blobs[photo_id]
            else:
                path = self.path_for(photo_id)
                if path is None or not path.exists():
                    raise PhotoNotFound(f"照片文件已丢失: {photo_id}")
                data = path.read_bytes()
            if verify_checksum:
                actual = _sha256_hex(data)
                expected = ref.get("sha256") or photo_id
                if len(expected) == 64 and actual != expected:
                    raise PhotoIntegrityError(
                        f"照片校验失败: 期望 sha256={expected[:16]}…, 实际={actual[:16]}…"
                    )
            return data

    def verify(self, photo_id: str) -> bool:
        try:
            self.read(photo_id)
            return True
        except (PhotoNotFound, PhotoIntegrityError, OSError):
            return False

    def wipe(self) -> None:
        with self._lock:
            self._index.clear()
            self._blobs.clear()
            if self.photos_dir is not None and self.photos_dir.exists():
                for child in self.photos_dir.iterdir():
                    if child.is_file() or child.is_symlink():
                        try:
                            child.unlink()
                        except OSError:
                            pass
                    elif child.is_dir():
                        import shutil
                        shutil.rmtree(child, ignore_errors=True)


# ---------------------------------------------------------------------------
# 记录存储：不可变停车记录 + 独立的实时占用表
# ---------------------------------------------------------------------------


class ParkingStore:
    """JSON 文件持久化的记录仓库（root=None 时纯内存）。"""

    def __init__(self, root: Path | str | None = None):
        self.root = Path(root) if root else None
        self._lock = threading.RLock()
        self.records: dict[str, dict[str, Any]] = {}
        self.occupancy: dict[str, dict[str, Any]] = {}
        self.photos = PhotoStore(self.root)
        if self.root is not None:
            self.root.mkdir(parents=True, exist_ok=True)
            self._load_json("records.json", self.records)
            self._load_json("occupancy.json", self.occupancy)

    def _load_json(self, name: str, target: dict[str, Any]) -> None:
        path = self.root / name  # type: ignore[operator]
        if not path.exists():
            return
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            backup = path.with_name(f"{name}.corrupt-{int(time.time())}")
            try:
                path.rename(backup)
            except OSError:
                pass
            return
        if isinstance(loaded, dict):
            target.update(loaded)

    def _flush_records(self) -> None:
        if self.root is not None:
            _atomic_write_json(self.root / "records.json", self.records)

    def _flush_occupancy(self) -> None:
        if self.root is not None:
            _atomic_write_json(self.root / "occupancy.json", self.occupancy)

    def put_record(self, record: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        """写入不可变记录；id 已存在时原样返回，绝不覆盖（修复串车改写）。"""
        with self._lock:
            rid = record["record_id"]
            if rid in self.records:
                return dict(self.records[rid]), False
            self.records[rid] = record
            self._flush_records()
            return dict(record), True

    def get_record(self, record_id: str) -> dict[str, Any] | None:
        with self._lock:
            record = self.records.get(record_id)
            return dict(record) if record else None

    def list_records(self, vehicle_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            records = [dict(r) for r in self.records.values()]
        if vehicle_id is not None:
            records = [r for r in records if _same_vehicle(r.get("vehicle_id"), vehicle_id)]
        records.sort(key=lambda r: (r.get("captured_at_epoch") is None,
                                     r.get("captured_at_epoch") or 0,
                                     r.get("saved_at") or ""))
        return records

    def put_occupancy(self, spot_key: str, snapshot: dict[str, Any]) -> None:
        with self._lock:
            self.occupancy[spot_key] = snapshot
            self._flush_occupancy()

    def get_occupancy(self, spot_key: str) -> dict[str, Any] | None:
        with self._lock:
            snap = self.occupancy.get(spot_key)
            return dict(snap) if snap else None

    def wipe(self) -> None:
        with self._lock:
            self.records.clear()
            self.occupancy.clear()
            self.photos.wipe()
            if self.root is not None:
                for name in ("records.json", "occupancy.json"):
                    path = self.root / name
                    try:
                        if path.exists():
                            path.unlink()
                    except OSError:
                        pass


def _same_vehicle(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return False
    sa, sb = str(a).strip(), str(b).strip()
    return sa == sb or sa.upper() == sb.upper()


def _spot_key(mall_id: str | None, floor: str | None, entrance_id: str | None,
              zone: str | None, spot_id: str | None) -> str:
    return "::".join(str(part or "?") for part in (mall_id or "default-mall", floor or "?",
                                                    entrance_id or "?", zone or "?", spot_id or "?"))


# ---------------------------------------------------------------------------
# 业务门面：捕获记录 / 找车 / 照片 / 占用同步
# ---------------------------------------------------------------------------


class ParkingFinder:
    """停车找车的核心业务对象。一个实例绑定一个数据目录（None = 纯内存）。"""

    def __init__(self, data_dir: Path | str | None = None):
        self.data_dir = Path(data_dir) if data_dir else None
        self.store = ParkingStore(self.data_dir)

    # -- 记录捕获 ---------------------------------------------------------

    def capture(self, item: dict[str, Any], options: dict[str, Any] | None = None) -> dict[str, Any]:
        """把一次停车观测规范化、校验、落盘为不可变找车记录。"""
        if not isinstance(item, dict):
            raise TypeError("capture 需要一个 dict 观测记录")
        options = options or {}
        now_override = options.get("now")

        mall_id = _first_present(item, _MALL_KEYS)
        mall_id = str(mall_id).strip() if mall_id is not None else None
        mall_name = mall_id if mall_id and any("一" <= ch <= "鿿" for ch in mall_id) else (
            str(_first_present(item, ("mall_name", "商场", "车库名称"))).strip()
            if _first_present(item, ("mall_name", "商场", "车库名称")) else mall_id
        )
        vehicle = _first_present(item, _VEHICLE_KEYS)
        vehicle_id = str(vehicle).strip() if vehicle is not None else None

        floor_res = resolve_floor(item)
        floor = floor_res.get("code")
        floor_level = floor_res.get("level")

        entrance_res = normalize_entrance(_first_present(item, _ENTRANCE_KEYS))
        # 入口文本里拆出的楼层前缀可以补楼层信号（如二维码 B2-A）
        if entrance_res is not None and entrance_res.get("floor_hint") and floor is None:
            hint_floor = entrance_res["floor_hint"]
            floor = hint_floor["code"]
            floor_level = hint_floor["level"]
            floor_res["warnings"].append("FLOOR_FROM_ENTRANCE_CODE: 楼层取自入口组合码前缀")
            floor_res["source"] = "entrance_code"
            floor_res["ok"] = True

        zone_raw = _first_present(item, _ZONE_KEYS)
        spot_res = parse_spot(_first_present(item, _SPOT_KEYS),
                              zone_hint=str(zone_raw).strip() if zone_raw is not None else None)
        zone = spot_res["zone"] if spot_res else (str(zone_raw).strip() if zone_raw is not None else None)
        spot = spot_res["spot"] if spot_res else None
        spot_id = spot_res["spot_id"] if spot_res else None

        captured_raw = _first_present(item, _TIME_KEYS)
        captured_iso, captured_epoch = _normalize_time(captured_raw)
        if captured_iso is None and now_override is not None:
            captured_iso, captured_epoch = _normalize_time(now_override)

        warnings = list(floor_res.get("warnings", []))
        missing: list[str] = []
        if floor is None:
            missing.append("楼层")
        if entrance_res is None:
            missing.append("入口")
            warnings.append("ENTRANCE_MISSING: 记录没有入口，同层多个入口时无法定位")
        if spot is None:
            missing.append("车位号")
        if vehicle_id is None:
            warnings.append("VEHICLE_MISSING: 未提供车辆标识，记录无法按车隔离")

        # 照片：把字节复制进持久仓库（绝不只引用临时路径）
        photo_ref = None
        photo_value = None
        for key in _PHOTO_KEYS:
            if key in item and item[key] not in (None, ""):
                photo_value = item[key]
                break
        if photo_value is None:
            path_value = _first_present(item, _PHOTO_PATH_KEYS)
            if path_value is not None:
                photo_value = path_value
        if photo_value is not None:
            mime_hint = _first_present(item, _MIME_KEYS)
            try:
                photo_ref = self.store.photos.save_value(
                    photo_value, mime=str(mime_hint) if mime_hint else None,
                    filename=str(_first_present(item, ("photo_name", "filename", "照片名")) or ""),
                    captured_at=captured_iso,
                )
            except (PhotoNotFound, ValueError, TypeError, OSError) as exc:
                warnings.append(f"PHOTO_SAVE_FAILED: {type(exc).__name__}: {exc}")

        entrance_id = entrance_res["entrance_id"] if entrance_res else None
        entrance_display = entrance_res["entrance"] if entrance_res else None
        entrance_label = entrance_res["entrance_label"] if entrance_res else None

        location_key = _spot_key(mall_id, floor, entrance_id, zone, spot_id)

        explicit_id = _first_present(item, _RECORD_ID_KEYS)
        if explicit_id is not None:
            record_id = str(explicit_id).strip()
        else:
            identity = [mall_id, floor, floor_level, entrance_id, zone, spot_id,
                        vehicle_id, captured_iso, photo_ref["photo_id"] if photo_ref else None]
            record_id = "rec_" + hashlib.sha256(_canonical_json(identity).encode("utf-8")).hexdigest()[:16]

        record = {
            "schema": SCHEMA_VERSION,
            "record_id": record_id,
            "mall_id": mall_id,
            "mall_name": mall_name,
            "vehicle_id": vehicle_id,
            "floor": floor,
            "floor_level": floor_level,
            "floor_source": floor_res.get("source"),
            "floor_confidence": floor_res.get("confidence"),
            "entrance": entrance_display,
            "entrance_id": entrance_id,
            "entrance_label": entrance_label,
            "zone": zone,
            "spot": spot,
            "spot_id": spot_id,
            "location_key": location_key,
            "captured_at": captured_iso,
            "captured_at_epoch": captured_epoch,
            "saved_at": _iso_now(),
            "photo": photo_ref,
            "complete": not missing,
            "missing": missing,
            "warnings": warnings,
        }
        record["guide"] = build_guide(record)

        stored, created = self.store.put_record(record)
        # 相同 record_id 的重复捕获保持首条快照不变（幂等 + 不可变）。
        return stored

    # -- 找车 -------------------------------------------------------------

    def find_my_car(self, vehicle_id: str | None = None, record_id: str | None = None, *,
                    online_resolver: Callable[..., Any] | None = None,
                    timeout: float = DEFAULT_TIMEOUT_SECONDS) -> dict[str, Any]:
        """按车辆或记录 id 从本地不可变记录找车；在线刷新有超时且不覆盖本地结论。"""
        record = None
        if record_id:
            record = self.store.get_record(str(record_id))
        elif vehicle_id is not None:
            records = self.store.list_records(vehicle_id=str(vehicle_id))
            record = records[-1] if records else None
        else:
            records = self.store.list_records()
            record = records[-1] if records else None

        if record is not None:
            result: dict[str, Any] = {
                "ok": True,
                "status": "found",
                "source": "local_record",
                "record": record,
                "record_id": record["record_id"],
                "guide": record.get("guide"),
                "message": "已从本机持久记录取到停车位置（地库无信号也可用）。",
                "online_status": "not_requested",
            }
            if online_resolver is not None:
                refresh = _bounded_call(online_resolver, timeout, record)
                if refresh.get("ok"):
                    result["online_status"] = "refreshed"
                    result["online_value"] = refresh.get("value")
                else:
                    result["online_status"] = refresh.get("reason", "unavailable")
                    result["online_error"] = refresh.get("error")
                    result["message"] = "本地记录可用；在线刷新未完成（" + result["online_status"] + "），不影响找车。"
            return result

        if online_resolver is not None:
            remote = _bounded_call(online_resolver, timeout, vehicle_id or record_id)
            if remote.get("ok") and remote.get("value"):
                return {"ok": True, "status": "found_online", "source": "online",
                        "record": remote["value"], "guide": (remote["value"] or {}).get("guide"),
                        "online_status": "ok", "message": "本地无记录，已从在线服务取到位置。"}
            reason = remote.get("reason", "error")
            return {"ok": False, "status": "offline_unavailable", "source": None, "record": None,
                    "guide": None, "online_status": reason,
                    "message": "地库无信号且本机没有可离线使用的停车记录，请先在有信号时完成一次记录。",
                    "retryable": True}

        return {"ok": False, "status": "not_found", "source": "local_record", "record": None,
                "guide": None, "online_status": "offline",
                "message": "本机没有匹配的停车记录。", "retryable": False}

    # -- 照片 -------------------------------------------------------------

    def open_photo(self, record_id: str | None = None, photo_id: str | None = None) -> dict[str, Any]:
        """返回可直接打开的持久照片路径与校验信息；记录里没有照片时给出明确错误。"""
        ref = None
        if photo_id:
            ref = self.store.photos.get_ref(photo_id)
        elif record_id:
            record = self.store.get_record(str(record_id))
            if record is None:
                raise KeyError(f"停车记录不存在: {record_id}")
            if not record.get("photo"):
                raise PhotoNotFound(f"记录 {record_id} 没有关联照片")
            ref = record["photo"]
        else:
            raise ValueError("open_photo 需要 record_id 或 photo_id")
        pid = ref["photo_id"]
        path = self.store.photos.path_for(pid)
        verified = self.store.photos.verify(pid)
        return {"ok": True, "photo_id": pid, "path": str(path) if path else None,
                "mime": ref.get("mime"), "size": ref.get("size"), "sha256": pid,
                "verified": verified, "storage": ref.get("storage", "durable")}

    def read_photo(self, record_id: str | None = None, photo_id: str | None = None) -> bytes:
        if photo_id is None and record_id is not None:
            record = self.store.get_record(str(record_id))
            if record is None:
                raise KeyError(f"停车记录不存在: {record_id}")
            if not record.get("photo"):
                raise PhotoNotFound(f"记录 {record_id} 没有关联照片")
            photo_id = record["photo"]["photo_id"]
        if photo_id is None:
            raise ValueError("read_photo 需要 record_id 或 photo_id")
        return self.store.photos.read(photo_id)

    # -- 实时占用流（与停车记录分离） -------------------------------------

    def sync_occupancy(self, spots: list[dict[str, Any]]) -> dict[str, Any]:
        """接收车位实时占用上报，只写占用表，绝不改动任何用户停车记录。"""
        updated = 0
        for spot in spots or []:
            if not isinstance(spot, dict):
                continue
            floor_signal = _first_present(spot, _FLOOR_KEYS) or _first_present(spot, _FLOOR_INDEX_KEYS)
            floor_res = resolve_floor(spot) if floor_signal else {"code": spot.get("floor")}
            entrance_res = normalize_entrance(_first_present(spot, _ENTRANCE_KEYS))
            spot_res = parse_spot(_first_present(spot, _SPOT_KEYS),
                                  str(spot.get("zone")).strip() if spot.get("zone") else None)
            mall_value = _first_present(spot, _MALL_KEYS)
            key = _spot_key(
                str(mall_value).strip() if mall_value is not None else spot.get("mall_id"),
                floor_res.get("code") if isinstance(floor_res, dict) else spot.get("floor"),
                entrance_res["entrance_id"] if entrance_res else spot.get("entrance_id"),
                spot_res["zone"] if spot_res else spot.get("zone"),
                spot_res["spot_id"] if spot_res else spot.get("spot_id"),
            )
            snapshot = {
                "spot_key": key,
                "occupied": bool(spot.get("occupied", spot.get("vehicle_id") is not None)),
                "vehicle_id": spot.get("vehicle_id") or spot.get("plate"),
                "updated_at": spot.get("updated_at") or _iso_now(),
                "raw": spot,
            }
            self.store.put_occupancy(key, snapshot)
            updated += 1
        return {"ok": True, "op": "sync_occupancy", "updated": updated}

    def list_records(self, vehicle_id: str | None = None) -> list[dict[str, Any]]:
        return self.store.list_records(vehicle_id=vehicle_id)

    def reset(self) -> None:
        self.store.wipe()


# ---------------------------------------------------------------------------
# 模块级批量接口（题目约定的 prepare / process / reset）
# ---------------------------------------------------------------------------

_LOCK = threading.RLock()
_GLOBAL_FINDER: ParkingFinder | None = None
_FINDER_REGISTRY: dict[str, ParkingFinder] = {}


def default_data_dir() -> Path:
    env_dir = os.environ.get("PARKING_FINDER_DATA_DIR")
    if env_dir:
        return Path(env_dir).expanduser()
    return Path(__file__).resolve().parent.parent / ".parking_data"


def _global_finder() -> ParkingFinder:
    global _GLOBAL_FINDER
    with _LOCK:
        if _GLOBAL_FINDER is None:
            _GLOBAL_FINDER = ParkingFinder(default_data_dir())
        return _GLOBAL_FINDER


def _finder_for_options(options: dict[str, Any] | None) -> ParkingFinder:
    options = options or {}
    if options.get("finder") is not None:
        return options["finder"]
    if "data_dir" not in options:
        return _global_finder()
    data_dir = options.get("data_dir")
    if data_dir is None:
        key = ":memory:"
    else:
        key = str(Path(data_dir).expanduser().resolve())
    with _LOCK:
        finder = _FINDER_REGISTRY.get(key)
        if finder is None:
            finder = ParkingFinder(data_dir)
            _FINDER_REGISTRY[key] = finder
        return finder


def prepare(items: Any = None) -> ParkingFinder | None:
    """预处理钩子。

    支持三种用法：

    * ``prepare(None)`` / ``prepare([])``：初始化默认管线；
    * ``prepare([record, ...])``：把一批停车观测预置进默认管线（与随后
      ``process`` 收到同一批数据时，靠稳定 record_id 幂等去重）；
    * ``prepare({"data_dir": "/path", "records": [...]})``：切换默认数据
      目录并可选预置记录。

    返回当前全局 :class:`ParkingFinder`（旧契约不要求返回值，调用方可忽略）。
    """
    global _GLOBAL_FINDER
    if isinstance(items, dict):
        data_dir = items.get("data_dir")
        with _LOCK:
            _GLOBAL_FINDER = ParkingFinder(data_dir)
            finder = _GLOBAL_FINDER
        for record in items.get("records") or []:
            finder.capture(record)
        return finder
    finder = _global_finder()
    if isinstance(items, Iterable) and not isinstance(items, (str, bytes, dict)):
        for item in items:
            finder.capture(item)
    return finder


def _detect_op(item: dict[str, Any]) -> str:
    raw_op = _first_present(item, ("op", "action", "operation", "type", "操作"))
    if raw_op is not None:
        op = str(raw_op).strip().lower()
        if op in _RECORD_OPS or "record" in op or "capture" in op or "park" in op or "记录" in op or "停车" in op:
            return "record"
        if op in _FIND_OPS or "find" in op or "locate" in op or "query" in op or "search" in op or "找车" in op or "查询" in op:
            return "find"
        if op in _PHOTO_OPS or "photo" in op or "image" in op or "照片" in op:
            return "photo"
        if op in _SYNC_OPS or "sync" in op or "feed" in op or "同步" in op:
            return "sync"
        if op in _LIST_OPS or "list" in op or "history" in op or "列表" in op:
            return "list"
        return op
    capture_keys = _FLOOR_KEYS + _ENTRANCE_KEYS + _SPOT_KEYS + _PHOTO_KEYS + _PHOTO_PATH_KEYS + _CODE_KEYS
    if any(_first_present(item, (key,)) is not None for key in capture_keys):
        return "record"
    if _first_present(item, _RECORD_ID_KEYS) is not None or _first_present(item, _VEHICLE_KEYS) is not None:
        return "find"
    return "unknown"


def _record_output(record: dict[str, Any]) -> dict[str, Any]:
    output: dict[str, Any] = {"ok": True, "op": "record", "record": record}
    for key in ("record_id", "mall_id", "mall_name", "vehicle_id", "floor", "floor_level",
                "floor_source", "entrance", "entrance_id", "entrance_label", "zone", "spot",
                "spot_id", "location_key", "captured_at", "complete", "missing", "warnings",
                "photo", "guide"):
        output[key] = record.get(key)
    return output


def _find_output(result: dict[str, Any]) -> dict[str, Any]:
    output = {"ok": result.get("ok", False), "op": "find"}
    output.update({k: v for k, v in result.items() if k != "record"})
    record = result.get("record")
    output["record"] = record
    if isinstance(record, dict):
        for key in ("record_id", "vehicle_id", "floor", "entrance", "entrance_id",
                    "entrance_label", "zone", "spot", "guide", "location_key"):
            output[key] = record.get(key)
    return output


def _dispatch(finder: ParkingFinder, item: Any, options: dict[str, Any], index: int) -> dict[str, Any]:
    if not isinstance(item, dict):
        return {"ok": False, "op": "unknown", "index": index,
                "error": "TypeError", "message": f"批次元素必须是 dict，收到 {type(item).__name__}"}
    op = _detect_op(item)
    try:
        if op == "record":
            return _record_output(finder.capture(item, options))
        if op == "find":
            vehicle = _first_present(item, _VEHICLE_KEYS)
            record_id = _first_present(item, _RECORD_ID_KEYS)
            result = finder.find_my_car(
                vehicle_id=str(vehicle).strip() if vehicle is not None else None,
                record_id=str(record_id).strip() if record_id is not None else None,
                online_resolver=options.get("online_resolver"),
                timeout=float(options.get("timeout", DEFAULT_TIMEOUT_SECONDS)),
            )
            return _find_output(result)
        if op == "photo":
            record_id = _first_present(item, _RECORD_ID_KEYS)
            photo_id = item.get("photo_id")
            info = finder.open_photo(record_id=str(record_id) if record_id else None,
                                     photo_id=str(photo_id) if photo_id else None)
            return {"ok": True, "op": "photo", **info}
        if op == "sync":
            spots = item.get("spots") or item.get("records") or []
            return finder.sync_occupancy(spots)
        if op == "list":
            vehicle = _first_present(item, _VEHICLE_KEYS)
            records = finder.list_records(vehicle_id=str(vehicle).strip() if vehicle is not None else None)
            return {"ok": True, "op": "list", "count": len(records), "records": records}
        return {"ok": False, "op": op, "index": index, "error": "UnknownOp",
                "message": f"不支持的操作类型: {op!r}"}
    except Exception as exc:  # 单条失败不拖垮整批，且输出条数与输入对齐
        return {"ok": False, "op": op, "index": index, "error": type(exc).__name__,
                "message": str(exc)}


def process(batch: Any, options: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """批量处理停车记录/查询/照片/同步操作。

    Args:
        batch: dict（单条）、dict 列表，或可迭代的 dict 批次；``None``/空
            批次返回 ``[]``。
        options: 可选 ``data_dir``（持久化目录）、``finder``（注入实例）、
            ``now``（固定当前时间，便于测试）、``timeout``（在线刷新超时秒）、
            ``online_resolver``（可选的在线取位置回调）。

    Returns:
        list[dict]: 与输入等长、顺序对齐的结果列表。
    """
    if batch is None:
        return []
    if isinstance(batch, dict):
        items = [batch]
    elif isinstance(batch, (str, bytes)):
        items = [batch]
    else:
        items = list(batch)
    if not items:
        # 空批次不初始化任何存储，保持无副作用（也不创建默认数据目录）。
        return []
    finder = _finder_for_options(options)
    return [_dispatch(finder, item, options or {}, index) for index, item in enumerate(items)]


def reset() -> None:
    """清空模块级管线状态与目录缓存（测试隔离用）。

    默认持久目录 ``.parking_data`` 与通过 options 使用过的临时目录都会被
    清空；业务代码直接构造的 :class:`ParkingFinder` 实例不受影响。
    """
    global _GLOBAL_FINDER
    with _LOCK:
        if _GLOBAL_FINDER is not None:
            try:
                _GLOBAL_FINDER.reset()
            except OSError:
                pass
        _GLOBAL_FINDER = None
        for finder in list(_FINDER_REGISTRY.values()):
            try:
                finder.reset()
            except OSError:
                pass
        _FINDER_REGISTRY.clear()
    return None


# ---------------------------------------------------------------------------
# 便捷函数（供脚本 / 外部调用直接使用）
# ---------------------------------------------------------------------------


def capture_location(item: dict[str, Any], options: dict[str, Any] | None = None) -> dict[str, Any]:
    return _finder_for_options(options).capture(item, options)


def find_my_car(vehicle_id: str | None = None, record_id: str | None = None,
                options: dict[str, Any] | None = None) -> dict[str, Any]:
    options = options or {}
    return _finder_for_options(options).find_my_car(
        vehicle_id=vehicle_id, record_id=record_id,
        online_resolver=options.get("online_resolver"),
        timeout=float(options.get("timeout", DEFAULT_TIMEOUT_SECONDS)),
    )


def open_photo(record_id: str | None = None, photo_id: str | None = None,
               options: dict[str, Any] | None = None) -> dict[str, Any]:
    return _finder_for_options(options).open_photo(record_id=record_id, photo_id=photo_id)


def read_photo(record_id: str | None = None, photo_id: str | None = None,
               options: dict[str, Any] | None = None) -> bytes:
    return _finder_for_options(options).read_photo(record_id=record_id, photo_id=photo_id)


# ---------------------------------------------------------------------------
# 端到端叙事演示：python3 -m mobile.pipeline
# ---------------------------------------------------------------------------

_MINIMAL_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


def main() -> int:
    import tempfile

    data_dir = Path(tempfile.mkdtemp(prefix="parking-finder-demo-"))
    print(f"[demo] 数据目录: {data_dir}")
    finder = ParkingFinder(data_dir)

    # 1) 停在 B2：信标给的是零基索引 1（旧实现会显示成 B1）
    rec_a = finder.capture({
        "vehicle_id": "粤B·A1234",
        "mall_name": "星河商场",
        "floor_index": 1,
        "floor_source": "beacon",
        "entrance": "东入口",
        "zone": "C",
        "spot": "C-128",
        "captured_at": "2026-12-11T14:05:00+08:00",
        "photo": _MINIMAL_PNG,
        "photo_filename": "b2-c128.jpg",
    })
    print(f"[1] 记录 A 楼层={rec_a['floor']} 入口={rec_a['entrance_label']} 车位={rec_a['spot']}")
    assert rec_a["floor"] == "B2"

    # 4) 同一层另一个 B2 入口（另一辆车的记录，证明两个入口都被完整保存）
    rec_b = finder.capture({
        "vehicle_id": "粤C·5678",
        "mall_name": "星河商场",
        "floor": "B2",
        "entrance": "西入口",
        "spot": "D-077",
        "captured_at": "2026-12-11T14:10:00+08:00",
        "photo": _MINIMAL_PNG,
    })
    print(f"[4] 记录 B 楼层={rec_b['floor']} 入口={rec_b['entrance_label']} 车位={rec_b['spot']}")
    assert rec_b["entrance_id"] != rec_a["entrance_id"]

    # 2) 地库无信号、App 重启：用同一目录新建实例（相当于三个月后/清缓存后）
    reopened = ParkingFinder(data_dir)
    found = reopened.find_my_car(vehicle_id="粤B·A1234")
    print(f"[2] 离线找车 status={found['status']} source={found['source']} -> {found['guide']}")
    assert found["status"] == "found" and found["record"]["record_id"] == rec_a["record_id"]

    # 3) 三小时后占用流显示 C-128 现在是另一辆车（带同一商场标识，位置键一致）
    reopened.sync_occupancy([{"mall_name": "星河商场", "floor": "B2", "entrance": "东入口",
                              "zone": "C", "spot": "C-128",
                              "vehicle_id": "粤B·99999", "updated_at": "2026-12-11T17:10:00+08:00"}])
    still_a = reopened.find_my_car(vehicle_id="粤B·A1234", record_id=rec_a["record_id"])
    print(f"[3] 串车事件后 A 的记录仍是: {still_a['record']['floor']} {still_a['record']['entrance']} "
          f"{still_a['record']['spot']}")
    assert still_a["record"]["spot"] == "C-128"
    occ = reopened.store.get_occupancy(rec_a["location_key"])
    assert occ["vehicle_id"] == "粤B·99999"

    # 5) 照片在“三个月后”仍可打开且校验一致
    photo_info = reopened.open_photo(record_id=rec_a["record_id"])
    photo_bytes = reopened.read_photo(record_id=rec_a["record_id"])
    print(f"[5] 照片可打开 path={photo_info['path']} verified={photo_info['verified']} bytes={len(photo_bytes)}")
    assert photo_info["verified"] and photo_bytes == _MINIMAL_PNG

    print("[demo] 五个业务问题的修复链路全部验证通过。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
