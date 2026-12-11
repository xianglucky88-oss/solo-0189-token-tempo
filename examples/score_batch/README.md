# 部分分数批次 · 共享暂存容量与离线核对示例

本目录的 `demo_manifest.json` 是一个固定的可复算批次（11 项部分分数、3 个输出），
覆盖以下关键语义：

- 同一时刻多个到达先占空间、随后才在时间槽取用（`t=2`、`t=5`、`t=8` 均有同刻事件）；
- 暂存项跨周期保留（`B-03` 在 `t=1` 到达，`t=12` 才取用，`cycle=4`）；
- 到达记录顺序与输出规定累加顺序不同（输出 `C` 的顺序是 `C-02, C-01, C-03`，
  但 `C-01` 比 `C-02` 更早到达）；
- 有符号整数加和后按设备界限双向饱和（`A` 的界限 `[-10, 10]`，`B` 的界限 `[0, 25]`）。

## 运行完整流程

在仓库根目录 `/workspace` 下：

```sh
# 内置演示：求解 + 执行 + 独立核对 + 重分片一致性 + 篡改检测演练，产物写到 artifacts/score_batch
python3 -m tokentempo.score_cli demo --out artifacts/score_batch

# 对任意真实清单一次性完成全流程（推荐）
python3 -m tokentempo.score_cli run examples/score_batch/demo_manifest.json \
    --out /tmp/score_run --shards 3

# 或分步执行
python3 -m tokentempo.score_cli solve  examples/score_batch/demo_manifest.json --out solution.json
python3 -m tokentempo.score_cli execute examples/score_batch/demo_manifest.json \
    --plan solution.json --out record.json
python3 -m tokentempo.score_cli audit  examples/score_batch/demo_manifest.json record.json \
    --plan solution.json
python3 -m tokentempo.score_cli shard-check examples/score_batch/demo_manifest.json --shards 3
python3 -m tokentempo.score_cli legacy-check
```

不带子命令时，第一个参数若是清单路径，等价于 `solve`：

```sh
python3 -m tokentempo.score_cli examples/score_batch/demo_manifest.json
```

退出码：`0` 成功；`1` 清单/用法错误；`2` 清单不可行（INFEASIBLE）；
`3` 实际记录核对失败；`4` 重分片与集中核算不一致。

## 清单格式（canonical schema）

```json
{
  "name": "demo-shared-score-batch",
  "cycle": 4,
  "outputs": [
    {
      "name": "B",
      "slots": [0, 6, 12, 14],
      "order": ["B-01", "B-02", "B-03", "B-04"],
      "deadline": 14,
      "bounds": [0, 25]
    }
  ],
  "items": [
    {"id": "B-03", "output": "B", "arrival": 1, "value": -5, "bytes": 30}
  ]
}
```

字段约定：

- `items`（或 `arrivals/records/samples/partial_scores`）按**到达记录顺序**排列；
  每项含稳定 `id`（或 `identity/sample_id`）、指定 `output`（或 `station/device`）、
  精确 `arrival`（或 `time/at/tick`，整数节拍或 `"3/2"` 有理串）、
  有符号整数 `value`（或 `score/points`）、非负 `bytes`（或 `size/occupancy`）。
- `outputs` 可为数组或按输出名键控的对象；每个输出给出：
  - `slots`（或 `time_slots/slot_times`）：该输出可执行的有限时间槽时刻，
    每个时刻至多处理该输出的一项；
  - `order`（或 `sequence/accumulation_order`）：必须遵循的累加顺序，
    是该输出全部项身份的一个排列；缺省时取到达记录在该输出上的子序列；
  - `deadline`（或 `due`）：本轮期限，所有槽位不得晚于它；
  - 饱和界限：`bounds: [lower, upper]`，或 `lower/min_value` + `upper/max_value`，
    或对称 `limit/saturation`（`±M`）；缺省表示不限幅。
- 顶层 `deadline/time_slots/bounds/limit` 可作为所有输出的默认值。

## 本演示的核算答案（已由测试与独立核对确认）

**最小共享容量 C\* = 55 字节**，峰值时刻 `t = 5`。峰值见证项为
`B-02 (20B) + B-03 (30B，t=1 到达后跨周期保留) + B-04 (5B) = 55B`。
该时刻在任何合法安排下这些项都仍在暂存中（贪心最早安排逐项分量最早，
任何合法安排的第 j 项槽位都不早于贪心第 j 项槽位），故更小容量不可能满足
全部到达、顺序、时槽与期限要求。

| 输出 | 顺序项 | 安排槽位 | 加和 raw | 交付分数（按原身份） | 饱和 |
| --- | --- | --- | --- | --- | --- |
| A `[-10,10]` | A-01 | 2 | 8 | **A-01 = 8** | — |
| A | A-02 | 4 | 17 | **A-02 = 10** | upper |
| A | A-03 | 8 | -20 | **A-03 = -10** | lower |
| A | A-04 | 10 | -5 | **A-04 = -5** | — |
| B `[0,25]` | B-01 | 0 | 10 | **B-01 = 10** | — |
| B | B-02 | 6 | 30 | **B-02 = 25** | upper |
| B | B-03 | 12 | 20 | **B-03 = 20** | —（跨周期保留） |
| B | B-04 | 14 | 27 | **B-04 = 25** | upper |
| C `[-50,50]` | C-02 | 2 | 4 | **C-02 = 4** | — |
| C | C-01 | 4 | 7 | **C-01 = 7** | — |
| C | C-03 | 8 | 6 | **C-03 = 6** | — |

各输出期末累计：`A=-5`、`B=25`、`C=6`。完整逐时刻占用表见
`/workspace/artifacts/score_batch/solution.json` 的 `plan.moments`
（`peak_after_arrival` 即同刻到达先占后的峰值口径）。

## 核对失败码

`audit` 子命令独立重算占用与逐项分数，任何不符都使 `ok=false` 并返回非零退出码：

| 代码 | 含义 |
| --- | --- |
| `RECORD_MISSING_ITEM` | 实际记录漏项 |
| `RECORD_DUPLICATE_ITEM` | 同一样本重复取用 |
| `RECORD_ENTRY_UNKNOWN` | 记录含清单外身份 |
| `PEAK_UNDERREPORTED` | 低报同刻（或全局）占用峰值 |
| `PEAK_OVERREPORTED` / `CAPACITY_MISMATCH` / `MOMENT_MISMATCH` | 峰值/时刻表不一致 |
| `MOMENT_MISSING` | 缺少占用核对点（含跨周期中间时刻） |
| `SATURATION_MISMATCH` / `SCORE_MISMATCH` | 中间饱和值或交付分数不实 |
| `RECORD_TIME_MISMATCH` | 实际取用时刻偏离所选安排 |
| `PLAN_*` | 所选安排本身不合法（槽位/到达/顺序/双占/期限/容量申报） |
| `NOT_MINIMAL` | 实际安排峰值高于独立核算的最小容量 |
| `SIGNATURE_MISMATCH` | 记录签名与内容重算不一致 |

`demo` 命令会在内存中构造六类失真记录并断言全部被对应代码检出，
结果保存在 `/workspace/artifacts/score_batch/tamper_checks.json`。

## Python API

```python
from tokentempo.score_batch import (
    demo_batch, solve_batch, execute_batch, solve_sharded,
    solution_to_dict, record_to_dict,
)
from tokentempo.score_audit import audit_record

batch = demo_batch()                 # 或 read_manifest("manifest.json")
solution = solve_batch(batch)        # feasible=False 时看 solution.reasons
record = execute_batch(batch, solution)
report = audit_record(batch, record, solution)
assert report.ok
shard = solve_sharded(batch, 3)      # shard.consistent 必须为 True
```

无分数的普通令牌回放仍由 `tokentempo.replay_audit.check` 按原规则核对，
`python3 -m tokentempo.score_cli legacy-check` 会在仓库自带演示图上执行该流程。
