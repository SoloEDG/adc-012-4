# ADC-012 多路复用流式帧解析与通道隔离工作台

提示词文档：[adc-012_提示词_1209.md](adc-012_提示词_1209.md)，共 6 个 0-1 代码生成题、6 个 Feature 迭代题。

每题从本项目同一份初始代码独立运行；0-1 题表示新增当前工程尚未具备的完整能力。复制单条完整题面给 Coding Agent，并提供本项目目录。详细启动和留存说明见[五项目跑题说明](../ADC-011-015_跑题说明.md)。


Python 3 标准库实现。五个职责模块是 `protocol`（帧格式）、`interleave`（交错输入夹具）、`channels`（通道组装状态）、`recovery`（取消与重新开启语义）、`validation`（任意切分对照）。运行 `python3 -m adc012` 查看交错消息；`python3 -m unittest discover -s tests -v` 检查逐字节切分、截断和通道隔离；`python3 bench.py` 测量固定交错流。

帧头为标志、通道编号、两字节大端载荷长度，数据帧可标记消息结束。取消只清空对应通道的部分消息；显式重新开启后可继续接收。每通道未完成消息限制为 1 MiB。

另有版本化的 `protocol_v2`、`session` 和 `delivery` 实验链路：帧携带通道代次及顺序，重复帧可核对，完成消息在消费确认前保留身份，取消只清理对应通道的待确认消息。V2 仍是单进程内的字节流与交付状态机，坏帧头后不宣称可无歧义自动恢复。

V2 会话现在可导出并恢复解析状态，保留任意字节切分处的未完成帧、各通道部分消息及消费确认记录。该状态由调用方保存；本项目还没有把状态写盘与外部消费动作组成原子事务。

`python3 bench_session.py` 在同一条 400 消息交错流上比较连续解析与中途保存/恢复，逐消息核对输出，并报告中位耗时、快照字节数和 Python 跟踪内存峰值。该负载只标定会话恢复本身，不代表外部消费者确认的事务成本。

`consumer` 增加了可观察的消费回执与逐消息确认工作流。测试可重复复现消费完成但会话尚未保存确认时的重复回执窗口；这正是当前基线的真实缺口，并非已解决的事务能力。

`records` 在完整消息交付后消费 JSON 载荷并保留消息身份，坏编码不会产生回执；它尚不能在未完成消息中发布完整记录。
`python3 bench_records.py` 测量 400 条完整记录的消费成本和 Python 跟踪内存。

## 有限乱序窗口增量重排与重送（Feature）

`adc012/reorder.py` 在 V2 严格 `Session` 之前增加了一层**按通道、按代次**的有界重排窗口 `ReorderSession`（`ReorderParser` 为别名）。它把补齐缺口后的有序帧流交给同一个 `Session`，所以组装、END 交付、CANCEL 清理、代次切换、消费确认与状态恢复都复用按序参考的同一套代码：

- `ReorderConfig(window_frames=8, window_bytes=65536)` 同时约束序号跨度（`sequence - release_cursor <= window_frames`）与每通道缓存待决字节；窗口内的乱序帧增量缓存，缺口补齐后按序号连续释放，消息仍按通道序号顺序交付。
- 相同 `(channel, epoch, sequence)` 的**一致重送**幂等吸收（`stats.identical_retransmits`）；内容摘要不一致抛 `ConflictingReplayError`，对已缓存和已释放序号都检查。旧代次迟到帧计数（`stats.late_epoch_frames`）后丢弃，与严格会话行为一致，绝不混入新代次。
- 超出序号跨度或缓存字节容量抛 `ReorderWindowExceeded`（稳定的 `reason`：`sequence_span` / `byte_capacity`，并携带 channel/epoch/sequence/cursor/容量字段）；被拒帧不进缓存，同一失败在任意字节切分下类型与字段一致。
- CANCEL 生效、OPEN 推进代次、显式 `close_window(channel)` / `close()` 都会清除该通道窗口中缓存的旧片段，并分别计入 `discarded_after_cancel_*`、`discarded_on_epoch_*`、`discarded_on_close_*`；取消或关窗后缓存的旧片段不会进入下一条消息。
- `ReorderSession.export_state()` / `restore()`（state version 2）保留任意字节切分处的未完成帧字节、各通道窗口的缓存帧/游标/已知摘要以及内层会话与交付确认状态。
- `ReorderStats.gap_fills` 记录每次补洞释放链的序列、释放帧数、`release_ns` 与本次交付身份；`adc012/reorder_check.py` 提供确定性的有界乱序/重送/旧代次夹具、全字节切分等价对照，以及与按序参考的配对耗时比较。

验证与度量：

```bash
python3 -m unittest discover -s tests -v   # 含 tests/test_reorder.py（21 个用例，全量 35 个）
python3 bench_reorder.py                   # 等价性/容量峰值/稳定失败/补洞耗时差 JSON
```

`bench_reorder.py` 的 24 个随机种子场景共核对 8496 次字节切分（另有逐字节驱动），全部满足：任意切分的输出互相一致，且各通道交付顺序、载荷与取消结果与按序输入参考相同；成功运行的每通道缓存峰值始终不超过 `window_bytes`、缓存帧数不超过 `window_frames`。`tests/test_reorder.py` 另对单通道与取消场景做逐切点断言、对 20 个随机场景做全切点对照，并用随机多段切分矩阵验证切分无关性。报告给出补洞释放中位耗时与按序参考 END 完成耗时的差值。
