# bmc-sensor-threshold-reconciler

机柜级 BMC 传感器阈值 / 恢复事件融合与保护决策系统。仅使用 Python 标准库，
面向“多个 BMC 对同一机柜的 CPU、内存、电源传感器上报阈值事件、时间源不同、
恢复事件晚于新阈值生效”的真实回放验收。

系统在离线事件流上完成四件事：

1. **跨 BMC / 跨传感器合并证据**：同一逻辑传感器的多个 BMC 通道投票融合；
   CPU 传感器缺失时，内存 / 电源等相关通道与冗余 BMC 告警仍能把真实过热
   判为 `CRITICAL`，缺失传感器永远不会被默认为健康（`UNKNOWN` 是一等状态）。
2. **时间与顺序重建**：统一时区与时钟偏差（每 BMC 静态偏置），按校正后的
   事件时间重放；阈值版本按采样时刻生效（阈值版本不回溯）；恢复事件按
   episode / 时间守卫，旧恢复、迟到恢复、晚于新阈值生效的恢复都不能清掉
   新的临界状态。
3. **保护动作与温度状态一致**：边沿触发 `THROTTLE` / `SHUTDOWN` 及释放，
   去抖、迟滞、闩锁与 episode 生命周期由同一状态机维护；强证据走快速路径，
   保证 critical → 动作输出 ≤ 2 秒。
4. **抑制短时共模误动作并约束资源**：机柜级相关性检测把“多节点同步、边缘
   小幅、短时”的温升识别为 common-mode 瞬态，先持有、超时才合并为一条机柜
   控制消息；风扇型突发在控制流量上合并为单条 rack 批次，状态按实体有界
   保留（不随事件数增长）。

内置确定性验收基准 `bmc_reconciler.acceptance`，复现任务中的两次事故并
注入节点时钟偏差，直接度量漏报率、误保护率、延迟与预算。

## 快速开始

```bash
# 运行全部 unittest（任务要求的验证命令）
python -m unittest discover -v

# 运行内置 SLA 验收基准（48 节点 / 480s / 9.3 万事件 + 内存压力），
# 打印漏报、误报率、延迟、控制流量与内存预算；--strict 时任一闸门失败返回 1
python -m bmc_reconciler acceptance --json examples/acceptance_report.json --strict

# 回放任意机架事件流（JSON 对象 / JSONL），输出完整决策 JSON
python -m bmc_reconciler replay --input examples/rack_events.json \
    --output examples/rack_result.json

# 兼容旧的单传感器切片状态机入口（旧格式 --input 自动走 legacy 引擎；
# 富机架格式（含 bmc_id/node_id/rack_id 等）会自动路由到 rack 引擎）
python -m bmc_reconciler --input examples/events.json
```

环境为 Python 3（代码按 3.8 语法编写，无第三方依赖；在 3.8–3.14 上均可
运行）。

## 验收指标与实测结果

`python -m bmc_reconciler acceptance` 使用固定随机种子生成带标签的机架流：
48 个节点、每节点 CPU / 内存 / PSU 温度 / PSU 功率四类传感器、1 秒级采样、
每 BMC 独立 ±8s 时钟偏置，并包含：

| 标签 | 场景 | 期望行为 |
| --- | --- | --- |
| `I1-masked-overheat` | node-7 真实持续过热，主 CPU 传感器在 onset 后立即缺失，内存/PSU/功率同步越限，冗余 RMC BMC 上报 critical（不同时钟） | 2s 内对 node-7 降频，零漏报 |
| `I2-local-sustained` | node-12 节点本地持续强临界（带 BMC critical 告警） | 立即降频，15s 去抖后关机闩锁 |
| `I3-rack-wide-cooling` | 全 48 节点持续临界（机柜冷却失效） | 48 个节点合并为 1 条 rack 降频 + 1 条 rack 关机批次 |
| `S1-common-spike` | 24 个节点同步出现约 4.5s、仅越临界 1–2.5°C 的短时共模温升，机柜入口同步抬升 | **零保护消息**，持有超时前冷却并记录 `common_transient_cancelled` |
| `F1-sensor-fault` | node-20 CPU 传感器在健康时段 missing/bad 20s | 状态保持 `UNKNOWN`，不产生热保护动作 |

默认规模实测（严格模式：注入偏置作为 `clock_offsets` 精确校正；2026-12 运行）：

```
critical misses             : 0
max critical->action latency: 1.000s (limit 2.0s)
false action rate           : 0.0000% [0/23088 node-slots] (limit 0.50%)
common spike rogue messages : 0; holds cancelled=24
fault-window rogue messages : 0
control messages            : 6 (budget 16); coalesced groups=2
retained state records      : 2053
auto clock alignment (无元数据): coverage misses=0, latency-anchored misses=0,
                                spike rogue=0, relative offset MAE≈0.06s
                                （所有 BMC 共享的公共时钟平移不可观测）
memory stress (200 节点 / 600s / 241,200 流式事件):
    tracemalloc peak ≈ 2.25 MiB (budget 96 MiB); state records=7800
```

指标定义见 `bmc_reconciler/acceptance.py`：

- **漏报**：每个带标签 `critical` 事件在 `[start, start+2s]` 内没有针对该
  节点（或其所属 rack 批次）的 `THROTTLE/SHUTDOWN` 触发。
- **延迟**：首个保护动作时间（校正时间轴）相对标签 onset 的差值；同时引擎
  在每条消息上输出 `latency_seconds`（相对本 episode 首个 critical 证据）。
- **错误保护动作率**：按“节点 × 1 秒槽位”统计，保护激活但该节点不在任何
  带标签 critical 窗口（含已闩锁关机的剩余时段）内的槽位占比，阈值 0.5%。
  另统计命令级 `unjustified_triggers`（严格模式必须为 0）。
- **控制流量预算**：`ControlGovernor` 固定窗口配额 + 同 tick 同类边合并；
  验收断言消息总数 ≤ 预算、单窗口不超配额、风扇突发被合并。
- **内存预算**：引擎只保留每实体最新投票、有界相关窗口（TTL）与定长历史；
  长流以生成器逐事件喂入并用 `tracemalloc` 测峰值。

## 输入格式

`replay` 接受 JSON 对象（`{"config": {...}, "events": [...]}`）、裸事件
数组或 `.jsonl`。事件在旧 schema 上扩展了机架拓扑与时钟字段，全部可选：

```json
{
  "config": {
    "clock_sync": "auto",
    "clock_offsets": {"bmc-node-7": 4.7},
    "critical_confirm_seconds": 1.0,
    "warning_confirm_seconds": 3.0,
    "release_confirm_seconds": 3.0,
    "shutdown_dwell_seconds": 15.0,
    "stale_after_seconds": 8.0,
    "unknown_action": "watch",
    "correlation_window_seconds": 12.0,
    "common_min_nodes": 4,
    "common_ratio": 0.25,
    "onset_spread_seconds": 6.0,
    "common_hold_seconds": 6.0,
    "coalesce_min_nodes": 2,
    "control_max_messages_per_window": 32,
    "control_window_seconds": 1.0,
    "replay_bucket_seconds": 1.0
  },
  "events": [
    {"type": "threshold", "rack_id": "rack-0", "node_id": "node-7",
     "bmc_id": "bmc-node-7", "sensor": "cpu_temp", "sensor_class": "cpu",
     "version": "v1", "effective_at": "2026-12-09T00:00:00Z",
     "warning": 80, "critical": 90, "unit": "C"},
    {"type": "reading", "rack_id": "rack-0", "node_id": "node-7",
     "bmc_id": "bmc-node-7", "sensor": "cpu_temp", "ts": "2026-12-09T00:02:00Z",
     "value": null, "quality": "missing"},
    {"type": "reading", "rack_id": "rack-0", "node_id": "node-7",
     "bmc_id": "bmc-node-7", "sensor": "mem_temp", "sensor_class": "memory",
     "ts": "2026-12-09T00:02:01Z", "value": 88, "unit": "C"},
    {"type": "alarm", "rack_id": "rack-0", "node_id": "node-7",
     "bmc_id": "bmc-rmc", "sensor": "cpu_temp", "severity": "critical",
     "alarm_id": "rmc-node-7-crit", "ts": "2026-12-09T00:02:01Z"}
  ]
}
```

字段约定：

- 时间支持 ISO-8601（`Z`/偏移/naive 按 UTC）、Unix 秒或 `datetime`。
- 拓扑：`rack_id` / `node_id`（或 `host`）/ `bmc_id`（或 `source`）；
  缺失时回退到 `rack-0` / `node-0` / `bmc-<node>`。传感器名可带节点前缀
  （`node7.cpu_temp`），并识别 `cpu/mem(ory)/dimm/psu/power/inlet/
  outlet/ambient/fan/board/gpu` 等同义词与 `sensor_class`。
- 读数 `value: null` 或 `quality ∈ {missing,bad,invalid,stale,uncertain,
  fault,error,unavailable,...}` 为无效样本；单位支持 °C/°F/K 偏移换算与
  `%`、`rpm`、`W/kW` 线性换算；未知单位或跨量纲不硬比，置 `UNKNOWN`。
- 告警 severity 支持 `critical/crit/fatal`、`warning/warn`、
  `recovery/recover/clear/ok/normal/deassert` 等别名，可选 `alarm_id`、`seq`。
- 时钟偏置约定 `offset = BMC 时钟 − 真实时间`（BMC 快为正），校正时间
  `true = reported − offset`。可经 `config.clock_offsets` 按 `bmc_id`
  提供，或在事件上写 `clock_offset_seconds` / `skew_seconds`
  （同义）/ `clock_correction_seconds`（反号）。`clock_sync="auto"`
  时用跨源临界 onset 共识窗口估计相对偏置；`"explicit"` 只用水印元数据；
  `"none"` 不校正。所有 BMC 共享的公共时钟平移在数学上不可观测，不影响
  节点内延迟与顺序判定。

## 状态与决策语义

**状态优先级（数值越大越优先）**：`CRITICAL(3) > WARNING(2) > UNKNOWN(1) > OK(0)`。

- 每个逻辑传感器 `(rack, node, canonical_sensor)` 聚合其所有 BMC/通道的
  读数票与告警票；某通道从未上报视为缺席而非 `OK`；无效/过期/单位异常产生
  明确的 `UNKNOWN` 票。整节点取 CPU/GPU/内存/板级/电源等热类传感器的最高
  优先级；机柜入口/环境类传感器只参与机柜相关性判定。
- **不确定 ≠ 健康**：`UNKNOWN` 永远不会被折叠成 `OK`。默认
  `unknown_action="watch"`：状态与审计保持 `UNKNOWN` 并发数据质量可见性，
  不对无热证据的缺传感器盲目降频（避免健康时段传感器抖动造成误保护）；
  当缺失的是 CPU/GPU 热路径而内存/电源等独立通道出现 `CRITICAL`（或
  `CRITICAL + WARNING` 佐证）时，融合层推断 `inferred_masked=True` 并按
  `CRITICAL` 快速保护。需要最大保守度可设 `unknown_action="throttle"`。
- **快速路径与确认窗口**：`CRITICAL` 且具备强证据（显式 BMC critical 告警、
  ≥2 个独立热传感器同时 critical、或缺失推断有佐证）当拍即输出
  `THROTTLE`（延迟≈0）；单通道边缘临界需连续
  `critical_confirm_seconds=1s` 确认，保证真实持续过热在 2s 内动作，而
  单样本噪声被滤除。`WARNING` 需持续 `warning_confirm_seconds=3s`。
- **关机**：节点 `CRITICAL` 连续达 `shutdown_dwell_seconds=15s`
  （`UNKNOWN` 期间保留计时，传感器临界后失联不抹 episode）先确保
  `THROTTLE` 已输出再发 `SHUTDOWN`，随后闩锁到回放结束（模拟关机不可
  自动恢复）。
- **释放**：已激活的 `THROTTLE` 只有在融合状态回到 `OK` 并持续
  `release_confirm_seconds=3s` 才发释放；`UNKNOWN` 不释放（保守保持）。
- **机柜共模闸门**：滑动 `correlation_window_seconds=12s` 内，若
  ≥ `common_min_nodes=4` 且占已知节点比例 ≥ `common_ratio=0.25` 的节点
  onset 聚集在 `onset_spread_seconds=6s` 内（可结合入口温度），判为
  `common-mode`。此时弱证据（非 strong）的逐节点降频请求进入持有：
  短瞬态在 `common_hold_seconds=6s` 内冷却则取消并记
  `common_transient_cancelled`（零控制消息）；持续超过持有窗则把整批节点
  合并为**一条** rack `THROTTLE`。强证据（严重告警/多通道佐证/缺失推断）
  与 `SHUTDOWN` 不受持有阻挡，安全优先。
- **顺序与恢复**：离线 `replay` 先做时钟校正，再按 `(corrected_time,
  规范 tie-break)` 排序、按 `replay_bucket_seconds=1s` 同拍批处理后评估，
  因而任意输入排列结果一致（测试用多种随机排列断言 actions/summary/budget
  完全相等）。阈值版本按读数校正后的采样时刻选择；恢复仅在不早于当前通道
  episode onset 时生效，更旧/迟到的恢复记 `stale_recovery_ignored`；
  指向已结束旧 episode 的 `alarm_id` 不会清除新 episode。
- **控制预算**：`ControlGovernor` 对同一拍同机柜同类边按
  `coalesce_min_nodes` 合并为 rack 批次；固定窗口配额
  `control_max_messages_per_window` 超限时进一步合并而非丢弃安全边
  （`budget_merges` 计数）。引擎状态按节点/传感器/通道有界，相关窗口按 TTL
  裁剪、历史 deque 定长。

## 输出结构

`replay(...).to_dict()`（CLI `--output` 写入）顶层包含：

- `actions` / `control_messages`：边沿控制消息，字段 `message_id, kind
  (THROTTLE/SHUTDOWN), phase (trigger/release), at(ISO), rack_id, scope
  (node/rack), targets[], reason, evidence[], latency_seconds, detail`。
- `nodes[]`：每节点最终 `health / strong / inferred_masked / emitted_tier
  / shutdown_latched / critical_sensors / warning_sensors / unknown_sensors
  / sensor_health`。
- `rack_patterns`：每机柜最新相关性判定（`common_mode / participants /
  spread_seconds / inlet_level / reason`）。
- `intervals`：把 rack 批次展开到节点的保护区间（用于指标核算）。
- `notes[]`：可审计事件（`unit_mismatch`、`stale_recovery_ignored`、
  `no_threshold_version`、`rack_common_transient_watch`、
  `common_transient_cancelled`、`action_log_truncated` 等）。
- `clock`：同步模式、各源估计/使用的偏置与残差。
- `budget`：控制消息数、单窗口峰值、合并组数、预算合并数、取消持有数、
  保留状态记录数、跟踪节点/传感器数。
- `summary`：事件/节点/传感器计数与各动作计数。

编程 API：

```python
from bmc_reconciler import RackGuard, RackConfig, replay, run_acceptance

report = replay(events, config=RackConfig(clock_sync="auto"))
for message in report.messages:
    print(message.at, message.kind, message.phase, message.scope, message.targets)

# 流式逐事件接入（实时部署）：
guard = RackGuard(RackConfig())
new_messages = guard.ingest(raw_event_dict)   # 内部按事件时间评估并返回新动作
guard.tick(now)                                # 无事件时推进去抖/过期
```

## 目录结构

```
bmc_reconciler/
  timeutil.py      # ISO-8601/epoch/datetime -> 统一 UTC
  units.py         # 温度偏移换算与线性单位（%、rpm、W/kW）
  models.py        # 旧版领域模型、枚举、配置与事件 coercion
  engine.py        # 旧版单传感器切片状态机 Reconciler（保持兼容）
  clock.py         # BMC 时钟偏置约定、显式校正、共识窗口自动对齐
  rack.py          # 机架融合引擎：身份归一化、通道融合、相关性闸门、
                   #   去抖策略、RackGuard、ControlGovernor、replay/ReplayReport
  acceptance.py    # 确定性事故流生成 + SLA 指标 + 内存压力 + CLI
  io.py            # 旧版 JSON/JSONL 加载与写出
  __main__.py      # CLI：默认 legacy 入口（富格式自动路由）、replay、acceptance
tests/
  test_reconciler.py        # 旧版 22 个语义/CLI/README 契约测试
  test_rack_reconciliation.py  # 机架融合/掩盖/共模/预算/时钟/延迟/乱序/CLI
  test_acceptance_sla.py    # 基准 SLA 闸门、内存预算、CLI、确定性
examples/
  events.json               # 旧版多语义示例（故意乱序）
  rack_events.json          # 紧凑机架示例（多 BMC + 偏置 + 两类事故）
  rack_result.json          # 该示例的回放结果
  acceptance_report.json    # 默认规模验收的完整指标报告
```

## 测试

```bash
python -m unittest discover -v          # 全部测试
python -m unittest tests.test_rack_reconciliation -v
python -m unittest tests.test_acceptance_sla -v
python -m unittest tests.test_reconciler -v
```

测试覆盖：短尖峰不误关机且乱序等价、持续临界升级关机并闩锁、旧/迟到恢复
守卫、单位换算与量纲冲突、多传感器冲突与缺失、阈值版本不回溯、多 BMC
冗余告警覆盖缺失传感器、相关通道推断掩盖型过热、UNKNOWN 策略两档、共模
短尖峰零动作与持续共模合并、预算配额合并、单传感器 2s 延迟、显式/自动
时钟偏置、4 种随机排列 canonical、CLI 端到端，以及验收基准的全部 SLA
闸门与内存预算。

## 兼容性与约束

- 仅使用 Python 标准库；语法保持 Python 3.8 兼容（无 PEP 604、无 `match`）。
- 离线 `replay` 为确定性批处理；`RackGuard.ingest` 支持流式逐事件，
  episode 守卫不依赖到达顺序，迟到的 critical 会立即补动作、迟到的旧恢复
  不会清状态。
- 设计为单机离线回放/边缘协调器；控制输出是可序列化的决策消息，实际
  下发（Redfish/IPMI/带外通道）由对接层完成，预算器保证输出流量有上界。
