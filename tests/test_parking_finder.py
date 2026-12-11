"""车库找车管线的业务验收测试：逐条覆盖用户描述的五个故障。

运行：``python3 -m pytest -q``
所有用例只用标准库与 tmp_path，不访问网络。
"""

from __future__ import annotations

import base64
import json
import time
from pathlib import Path

import pytest

from mobile import pipeline
from mobile.pipeline import (
    ParkingFinder,
    PhotoIntegrityError,
    PhotoNotFound,
    normalize_entrance,
    parse_floor,
    process,
    reset,
    resolve_floor,
)

PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)
JPEG_BYTES = b"\xff\xd8\xff\xe0" + b"0" * 64 + b"\xff\xd9"


@pytest.fixture(autouse=True)
def _reset_module_pipeline():
    reset()
    yield
    reset()


# ---------------------------------------------------------------------------
# 接口约定
# ---------------------------------------------------------------------------


def test_api_surface():
    for name in ("prepare", "process", "reset"):
        assert callable(getattr(pipeline, name))
    assert reset() is None


def test_empty_and_none_batch():
    assert process([]) == []
    assert process(None) == []


def test_dict_item_is_wrapped_and_output_aligned(tmp_path):
    outs = process({"floor": "B2", "entrance": "东入口", "spot": "A-1"},
                   options={"data_dir": str(tmp_path)})
    assert len(outs) == 1
    assert outs[0]["ok"] is True
    assert outs[0]["floor"] == "B2"


def test_batch_count_aligns_and_bad_item_is_isolated(tmp_path):
    batch = [
        {"record_id": "r1", "floor": "B2", "entrance": "东入口", "spot": "A-1"},
        "not-a-dict",
        {"record_id": "r3", "floor": "B1", "entrance": "西入口", "spot": "B-2"},
    ]
    outs = process(batch, options={"data_dir": str(tmp_path)})
    assert len(outs) == 3
    assert outs[0]["ok"] is True and outs[0]["record_id"] == "r1"
    assert outs[1]["ok"] is False and outs[1]["error"] == "TypeError"
    assert outs[2]["ok"] is True and outs[2]["floor"] == "B1"


def test_inputs_not_mutated(tmp_path):
    item = {"record_id": "r", "floor": "B2", "entrance": "东入口", "spot": "A-1",
            "photo": PNG_1X1}
    snapshot = json.loads(json.dumps(item, default=lambda b: f"<bytes {len(b)}>"))
    process([item], options={"data_dir": str(tmp_path)})
    assert item["record_id"] == "r" and item["floor"] == "B2" and item["spot"] == "A-1"
    assert snapshot["floor"] == "B2"


def test_deterministic_and_reset_isolation(tmp_path):
    options = {"data_dir": str(tmp_path)}
    payload = [{"record_id": "fixed-1", "captured_at": "2026-12-11T14:00:00+08:00",
                "floor": "B2", "entrance": "东入口", "spot": "C-128",
                "vehicle_id": "粤A1"}]
    a = process(payload, options=options)
    b = process(payload, options=options)
    assert a == b
    reset()
    c = process(payload, options=options)
    # 磁盘持久化 + 稳定 record_id：reset 后重新加载仍得到同一条记录
    assert c[0]["record_id"] == a[0]["record_id"]
    assert c[0]["floor"] == "B2" and c[0]["spot"] == "C-128"


# ---------------------------------------------------------------------------
# 故障 1：停在 B2 却显示 B1（零基索引差一）
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("token,expected", [
    ("B2", "B2"), ("b2", "B2"), ("B2层", "B2"), (" B2 层 ", "B2"),
    ("负二层", "B2"), ("地下二层", "B2"), ("负2层", "B2"), ("地下2层", "B2"),
    ("-2", "B2"), (-2, "B2"),
])
def test_floor_text_forms_parse_to_b2(token, expected):
    assert parse_floor(token)["code"] == expected


def test_bare_positive_number_needs_basement_hint():
    assert parse_floor("2")["code"] == "F2"
    assert parse_floor("2", basement=True)["code"] == "B2"
    assert parse_floor(2, basement=True)["code"] == "B2"
    # 零基索引：0 -> B1，1 -> B2（旧 bug：索引 1 被当成 B1）
    assert parse_floor(0, zero_based=True)["code"] == "B1"
    assert parse_floor(1, zero_based=True)["code"] == "B2"
    assert parse_floor(2, zero_based=True)["code"] == "B3"


def test_beacon_zero_based_index_recorded_as_b2(tmp_path):
    finder = ParkingFinder(tmp_path)
    rec = finder.capture({
        "vehicle_id": "粤B12345", "mall_name": "星光商场",
        "floor_index": 1, "floor_source": "beacon",
        "entrance": "东入口", "spot": "C-128",
    })
    assert rec["floor"] == "B2"
    assert rec["floor_level"] == -2
    assert rec["floor_source"] == "beacon"


def test_explicit_floor_beats_conflicting_sensor(tmp_path):
    resolution = resolve_floor({
        "floor": "B2", "floor_source": "user_confirmed",
        "floor_index": 0,  # 信标误报 B1
    })
    assert resolution["code"] == "B2"
    assert any("FLOOR_SIGNAL_CONFLICT" in w for w in resolution["warnings"])

    rec = ParkingFinder(tmp_path).capture({
        "floor": "B2", "floor_index": 0, "entrance": "A", "spot": "A-1",
    })
    assert rec["floor"] == "B2"


def test_floor_prefix_in_qr_code_is_used(tmp_path):
    rec = ParkingFinder(tmp_path).capture({
        "qr_code": "B2-WEST", "entrance": "WEST", "spot": "W-9",
    })
    assert rec["floor"] == "B2"
    assert rec["entrance_id"] == "WEST"


def test_missing_floor_is_flagged_not_fabricated(tmp_path):
    rec = ParkingFinder(tmp_path).capture({"entrance": "东入口", "spot": "A-1"})
    assert rec["floor"] is None
    assert rec["complete"] is False
    assert "楼层" in rec["missing"]
    assert any("FLOOR_MISSING" in w for w in rec["warnings"])


# ---------------------------------------------------------------------------
# 故障 2：地库无信号一直转圈 -> 离线本地记录即时返回，在线刷新有超时
# ---------------------------------------------------------------------------


def test_find_car_works_offline_after_restart(tmp_path):
    finder = ParkingFinder(tmp_path)
    finder.capture({"record_id": "offline-1", "vehicle_id": "粤B1", "mall_name": "M",
                    "floor": "B2", "entrance": "东入口", "spot": "C-128"})
    # 模拟 App 被杀、三个月后重新打开、地库无信号：全新实例读同一持久目录
    reopened = ParkingFinder(tmp_path)
    started = time.perf_counter()
    result = reopened.find_my_car(vehicle_id="粤B1")
    elapsed = time.perf_counter() - started
    assert result["status"] == "found"
    assert result["source"] == "local_record"
    assert result["record"]["spot"] == "C-128"
    assert elapsed < 1.0


def test_slow_online_refresh_times_out_and_keeps_local_result(tmp_path):
    finder = ParkingFinder(tmp_path)
    finder.capture({"record_id": "offline-2", "vehicle_id": "粤B2",
                    "floor": "B2", "entrance": "A", "spot": "A-1"})

    def slow_resolver(_record):
        time.sleep(2.0)
        return {}

    started = time.perf_counter()
    result = finder.find_my_car(vehicle_id="粤B2", online_resolver=slow_resolver, timeout=0.1)
    elapsed = time.perf_counter() - started
    assert result["status"] == "found"
    assert result["online_status"] == "timeout"
    assert elapsed < 1.5  # 不会跟着在线调用一起转 2 秒


def test_online_failure_without_local_record_returns_unavailable():
    finder = ParkingFinder()  # 纯内存、空记录

    def broken_resolver(_key):
        raise ConnectionError("no signal")

    result = finder.find_my_car(vehicle_id="粤B9", online_resolver=broken_resolver, timeout=0.2)
    assert result["status"] == "offline_unavailable"
    assert result["ok"] is False and result["retryable"] is True
    assert result["online_status"] == "error"

    empty = finder.find_my_car(vehicle_id="粤B9")
    assert empty["status"] == "not_found"


def test_process_find_op_offline_via_module(tmp_path):
    options = {"data_dir": str(tmp_path)}
    process([{"record_id": "q1", "vehicle_id": "粤B3", "floor": "B2",
              "entrance": "东入口", "spot": "C-1"}], options=options)
    outs = process([{"op": "find", "vehicle_id": "粤B3"}], options=options)
    assert outs[0]["status"] == "found"
    assert outs[0]["source"] == "local_record"
    assert outs[0]["spot"] == "C-1"


# ---------------------------------------------------------------------------
# 故障 3：三小时后车位号变成另一辆车的 -> 不可变快照 + 占用表分离 + 车辆隔离
# ---------------------------------------------------------------------------


def test_occupancy_feed_for_other_car_never_rewrites_record(tmp_path):
    finder = ParkingFinder(tmp_path)
    rec_a = finder.capture({
        "record_id": "car-a-parking", "vehicle_id": "粤A12345", "mall_name": "星河商场",
        "floor": "B2", "entrance": "东入口", "zone": "C", "spot": "C-128",
        "captured_at": "2026-12-11T14:00:00+08:00",
    })
    record_file = tmp_path / "records.json"
    before = record_file.read_text(encoding="utf-8")

    # 三小时后，实时占用流上报同一车位现在停着另一辆车
    summary = finder.sync_occupancy([{
        "mall_name": "星河商场", "floor": "B2", "entrance": "东入口", "zone": "C",
        "spot": "C-128", "vehicle_id": "粤B99999",
        "updated_at": "2026-12-11T17:00:00+08:00",
    }])
    assert summary["updated"] == 1

    # 用户记录文件字节级不变，A 的记录仍是 C-128 / 粤A12345
    assert record_file.read_text(encoding="utf-8") == before
    reopened = ParkingFinder(tmp_path)
    got = reopened.find_my_car(record_id="car-a-parking")
    assert got["record"]["spot"] == "C-128"
    assert got["record"]["vehicle_id"] == "粤A12345"
    occupancy = reopened.store.get_occupancy(rec_a["location_key"])
    assert occupancy["vehicle_id"] == "粤B99999"
    assert occupancy["occupied"] is True


def test_same_record_id_capture_is_idempotent_no_overwrite(tmp_path):
    finder = ParkingFinder(tmp_path)
    first = finder.capture({"record_id": "same-id", "vehicle_id": "粤A",
                            "floor": "B2", "entrance": "东入口", "spot": "C-128"})
    second = finder.capture({"record_id": "same-id", "vehicle_id": "粤B",
                             "floor": "B2", "entrance": "西入口", "spot": "D-999"})
    assert second["spot"] == first["spot"] == "C-128"
    assert second["vehicle_id"] == "粤A"
    records = json.loads((tmp_path / "records.json").read_text(encoding="utf-8"))
    assert len(records) == 1


def test_other_vehicle_same_spot_gets_own_record(tmp_path):
    finder = ParkingFinder(tmp_path)
    a = finder.capture({"vehicle_id": "粤A", "floor": "B2", "entrance": "东入口", "spot": "C-128"})
    b = finder.capture({"vehicle_id": "粤B", "floor": "B2", "entrance": "东入口", "spot": "C-128"})
    assert a["record_id"] != b["record_id"]
    assert len(finder.list_records()) == 2
    assert [r["record_id"] for r in finder.list_records(vehicle_id="粤A")] == [a["record_id"]]


# ---------------------------------------------------------------------------
# 故障 4：同层两个 B2 入口，只存楼层 -> 完整位置元组含入口
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("raw,expected_id,expected_label", [
    ("东入口", "EAST", "东入口"),
    ("西入口", "WEST", "西入口"),
    ("东门", "EAST", "东入口"),
    ("EAST", "EAST", "东入口"),
    ("A入口", "A", "A入口"),
    ("入口B", "B", "B入口"),
    ("1号入口", "1", "1号入口"),
    ("2号门", "2", "2号入口"),
])
def test_entrance_normalization_aliases(raw, expected_id, expected_label):
    info = normalize_entrance(raw)
    assert info["entrance_id"] == expected_id
    assert info["entrance_label"] == expected_label


def test_two_b2_entrances_are_distinct_locations(tmp_path):
    finder = ParkingFinder(tmp_path)
    east = finder.capture({"record_id": "e", "mall_name": "M", "floor": "B2",
                           "entrance": "东入口", "spot": "C-128"})
    west = finder.capture({"record_id": "w", "mall_name": "M", "floor": "B2",
                           "entrance": "西入口", "spot": "C-128"})
    assert east["floor"] == west["floor"] == "B2"
    assert east["entrance_id"] != west["entrance_id"]
    assert east["location_key"] != west["location_key"]
    assert "东入口" in east["guide"] and "西入口" in west["guide"]

    found_east = finder.find_my_car(record_id="e")
    assert "东入口" in found_east["guide"]
    assert found_east["record"]["entrance_id"] == "EAST"


def test_entrance_in_combined_qr_token_is_captured(tmp_path):
    info = normalize_entrance("B2-A")
    assert info["entrance_id"] == "A"
    assert info["floor_hint"]["code"] == "B2"


# ---------------------------------------------------------------------------
# 故障 5：照片三个月后打不开 -> 持久化、内容寻址、校验、源文件可删
# ---------------------------------------------------------------------------


def test_photo_bytes_persist_and_reopen_after_new_instance(tmp_path):
    finder = ParkingFinder(tmp_path)
    rec = finder.capture({"record_id": "photo-1", "floor": "B2", "entrance": "东入口",
                          "spot": "A-1", "photo": PNG_1X1, "photo_filename": "pos.png"})
    ref = rec["photo"]
    assert ref["mime"] == "image/png" and ref["ext"] == "png"
    assert (tmp_path / "photos" / ref["file"]).exists()

    reopened = ParkingFinder(tmp_path)
    info = reopened.open_photo(record_id="photo-1")
    assert info["verified"] is True
    assert Path(info["path"]).is_file()
    assert reopened.read_photo(record_id="photo-1") == PNG_1X1


def test_photo_source_path_is_copied_and_source_can_be_deleted(tmp_path):
    source = tmp_path / "original-shot.jpg"
    source.write_bytes(JPEG_BYTES)
    data_dir = tmp_path / "store"
    finder = ParkingFinder(data_dir)
    rec = finder.capture({"record_id": "photo-path", "floor": "B2", "entrance": "A",
                          "spot": "A-1", "photo_path": str(source)})
    assert rec["photo"]["mime"] == "image/jpeg"
    source.unlink()  # 模拟系统清理缓存/原文件

    reopened = ParkingFinder(data_dir)
    assert reopened.read_photo(record_id="photo-path") == JPEG_BYTES


def test_base64_data_uri_photo_supported(tmp_path):
    data_uri = "data:image/png;base64," + base64.b64encode(PNG_1X1).decode()
    finder = ParkingFinder(tmp_path)
    rec = finder.capture({"floor": "B2", "entrance": "A", "spot": "A-1", "photo": data_uri})
    assert rec["photo"]["mime"] == "image/png"
    assert finder.read_photo(record_id=rec["record_id"]) == PNG_1X1


def test_corrupted_photo_detected(tmp_path):
    finder = ParkingFinder(tmp_path)
    rec = finder.capture({"record_id": "photo-corrupt", "floor": "B2", "entrance": "A",
                          "spot": "A-1", "photo": PNG_1X1})
    photo_path = Path(rec["photo"]["path"])
    raw = bytearray(photo_path.read_bytes())
    raw[10] ^= 0xFF
    photo_path.write_bytes(bytes(raw))
    assert finder.store.photos.verify(rec["photo"]["photo_id"]) is False
    with pytest.raises(PhotoIntegrityError):
        finder.read_photo(record_id="photo-corrupt")
    info = finder.open_photo(record_id="photo-corrupt")
    assert info["verified"] is False


def test_missing_photo_raises_clear_error(tmp_path):
    finder = ParkingFinder(tmp_path)
    finder.capture({"record_id": "no-photo", "floor": "B2", "entrance": "A", "spot": "A-1"})
    with pytest.raises(PhotoNotFound):
        finder.open_photo(record_id="no-photo")
    with pytest.raises(PhotoNotFound):
        finder.open_photo(photo_id="deadbeef" * 8)


def test_arbitrary_photo_bytes_are_still_stored(tmp_path):
    finder = ParkingFinder(tmp_path)
    payload = b"these are not real image bytes but must survive"
    rec = finder.capture({"floor": "B2", "entrance": "A", "spot": "A-1",
                          "photo": payload, "photo_filename": "shot.bin"})
    assert finder.read_photo(record_id=rec["record_id"]) == payload


# ---------------------------------------------------------------------------
# 经由题目约定的 process 接口跑完整叙事批次
# ---------------------------------------------------------------------------


def test_full_narrative_through_process_interface(tmp_path):
    options = {"data_dir": str(tmp_path)}
    batch = [
        # 停车拍照记录 A：信标零基索引 1 => B2；东入口；真实 PNG
        {"record_id": "story-a", "vehicle_id": "粤B·A1234", "mall_name": "星河商场",
         "floor_index": 1, "entrance": "东入口", "zone": "C", "spot": "C-128",
         "captured_at": "2026-12-11T14:05:00+08:00", "photo": PNG_1X1},
        # 同层另一个 B2 入口（西）
        {"record_id": "story-b", "vehicle_id": "粤C·5678", "mall_name": "星河商场",
         "floor": "B2", "entrance": "西入口", "spot": "D-077",
         "captured_at": "2026-12-11T14:10:00+08:00", "photo": JPEG_BYTES},
        # 回来找车（无信号环境下直接读本地）
        {"op": "find", "vehicle_id": "粤B·A1234"},
        # 打开三个月前的照片
        {"op": "photo", "record_id": "story-a"},
        # 三小时后的占用流：C-128 换成另一辆车
        {"op": "sync", "spots": [{"mall_name": "星河商场", "floor": "B2", "entrance": "东入口",
                                  "zone": "C", "spot": "C-128", "vehicle_id": "粤B·99999"}]},
        # 再次找 A：记录不得被占用流改写
        {"op": "find", "record_id": "story-a"},
    ]
    outs = process(batch, options=options)
    assert len(outs) == len(batch)

    rec_a = outs[0]
    assert rec_a["floor"] == "B2" and rec_a["entrance_id"] == "EAST"
    assert rec_a["spot"] == "C-128"
    assert rec_a["photo"]["sha256"] == rec_a["photo"]["photo_id"]
    assert rec_a["photo"]["mime"] == "image/png"

    rec_b = outs[1]
    assert rec_b["floor"] == "B2" and rec_b["entrance_id"] == "WEST"

    find_first = outs[2]
    assert find_first["status"] == "found" and find_first["source"] == "local_record"
    assert find_first["record_id"] == "story-a"

    photo_out = outs[3]
    assert photo_out["ok"] is True and photo_out["verified"] is True
    assert Path(photo_out["path"]).is_file()

    sync_out = outs[4]
    assert sync_out["updated"] == 1

    find_again = outs[5]
    assert find_again["record"]["spot"] == "C-128"
    assert find_again["record"]["vehicle_id"] == "粤B·A1234"

    # 持久化文件确实落在数据目录
    assert (tmp_path / "records.json").exists()
    assert (tmp_path / "occupancy.json").exists()
    assert list((tmp_path / "photos").glob("*"))


def test_prepare_seeds_then_process_is_idempotent(tmp_path):
    pipeline.prepare({"data_dir": str(tmp_path), "records": [
        {"record_id": "seed-1", "floor": "B2", "entrance": "东入口", "spot": "A-1"}]})
    outs = pipeline.process([
        {"record_id": "seed-1", "floor": "B2", "entrance": "东入口", "spot": "A-1"},
        {"record_id": "seed-2", "floor": "B1", "entrance": "B", "spot": "B-2"},
    ])
    assert [o["record_id"] for o in outs] == ["seed-1", "seed-2"]
    records = json.loads((tmp_path / "records.json").read_text(encoding="utf-8"))
    assert set(records) == {"seed-1", "seed-2"}
    pipeline.reset()
