# pairwise-parking-finder-budget

## 场景

在商场地下车库停完车拍了张照记位置，出来找了二十分钟

## 说明

这是一个业务项目，入口在 mobile/pipeline.py。请根据业务需求修复现有实现，并保持现有目录结构与接口约定。

## 修复内容

`mobile/pipeline.py` 仍是题目约定的三个对外接口 `prepare(items)`、`process(batch, options=None)`、`reset()`，内部实现了一套离线优先的车库找车记录管线（仅用 Python 标准库），五个故障逐条对应：

1. **停在 B2 却显示 B1**：楼层统一归一化为 `B1/B2/F1…` 规范编码；地库信标常用的零基层索引显式 `index+1`（索引 1 解析为 B2）；用户填写、二维码前缀、气压高度等多源信号按置信度合并，冲突写 `FLOOR_SIGNAL_CONFLICT` 告警，用户确认值优先。见 `parse_floor`、`resolve_floor`。
2. **地库无信号一直转圈**：找车先读本地持久记录并立即返回（`source=local_record`）；可选在线刷新经 `_bounded_call` 加超时，超时/失败只标记 `online_status`，不阻塞结果、不抛异常。整条管线不发起任何网络请求，`unshare -n` 断网下测试与演示均通过。
3. **三小时后车位号变成另一辆车的**：每条停车记录有稳定 `record_id`，位置是捕获时刻快照，`ParkingStore.put_record` 对已存在 id 只返回原记录、永不覆盖；外部占用上报写入独立的 `occupancy.json`，查询按 `vehicle_id` 隔离。
4. **同层两个 B2 入口只存楼层**：位置身份是 `(商场, 楼层, 入口, 分区, 车位)` 完整元组；`normalize_entrance` 兼容 `东入口/东门/A入口/1号入口/EAST/B2-A` 等写法并生成稳定 `entrance_id`；缺入口的记录标记 `complete=False` 并在指引里注明缺失。
5. **照片三个月后打不开**：照片在捕获时把字节复制进持久目录的内容寻址仓库 `.parking_data/photos/<sha256>.<ext>`，按魔数识别格式、原子落盘、读取时重算 SHA-256；只引用持久文件而非缓存临时路径或过期 URL，源文件删除、App 重启/目录重开后仍可打开，损坏会抛 `PhotoIntegrityError`。

批量接口按条目分发操作：默认是停车记录捕获；项里带 `op: "find"|"photo"|"sync"|"list"` 可触发找车、取照片、占用同步、列表。输入键名兼容中英文常见别名，单条失败返回 `ok:false` 的结果且输出条数与输入对齐。数据目录可用 `options={"data_dir": ...}`、环境变量 `PARKING_FINDER_DATA_DIR` 或 `ParkingFinder(data_dir=...)` 指定；不传时用仓库根下 `.parking_data/`（已在 `.gitignore`），`data_dir=None` 为纯内存模式。

## 验证

```bash
python3 -m pytest -q                 # 46 个业务用例，覆盖五个故障与接口约定
python3 -m mobile.pipeline           # 按用户叙事跑一遍端到端演示（临时目录）
```

`tests/test_parking_finder.py` 中的用例全部使用 `tmp_path`，不依赖网络或第三方包。
