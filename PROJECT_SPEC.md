# Token Tempo 算法规格

为反复启动的流水线计算带初始令牌的事件依赖、周期吞吐上界、关键瓶颈及上线变更后的延迟。

## Timing semantics

A channel has a nonnegative rational delay and integer initial token stock. Firing consumes one incoming token per channel and creates one outgoing token after its delay. Station firing times are nondecreasing and can have external release constraints.

## Replay

An event with index `i` on the destination uses upstream event `i - tokens` once initial tokens run out. Zero-token links define same-round precedence. A zero-token cycle deadlocks even when all delays on that cycle are zero.

## Period certificate

The delay-to-token ratio of each feedback ring is a lower bound on the feasible period. Exactness is certified by a feasible station phase assignment. A bounded cycle scan can return an incomplete bottleneck set. The throughput API models the internal graph. External release clocks apply to finite replay.

## Diagnostics and scale

Replay records co-critical causes and evaluates deadline violations. Channel inventory accounts for arrivals before consumption at equal times. The event budget limits replay size, and exhaustive simple-cycle search can be expensive on dense graphs.

## 求密集事件图周期与完整临界通道

`optimal_period` uses integer Bellman–Ford separation to avoid simple-cycle enumeration. Each unsuccessful feasibility probe yields a concrete cycle lower bound. Once the interval is narrower than the gap between distinct admissible scaled ratios, the solver verifies the exact period with a phase certificate. The strongly connected components of tight edges recover all critical channels, including parallel arcs and tied cycles. `max_probes` bounds the search; a converged result uses one additional certificate pass.

## Replay and inventory benchmark

The benchmark times the public replay and inventory calls from an already
constructed graph through materialization of both results. Each sample
includes the full event history and every channel inventory timeline. The
initial warm-up, independent checks, output signature and optional profiler
run outside the timing samples. Total, replay and inventory timings are
reported in nanoseconds. Each phase uses its own median, so the phase medians
may sum to a different value from the median total. `--memory` captures
peak resident bytes for a single process run through output materialization,
including interpreter startup and workload setup, before any validation.
The pre-workflow high-water mark is also reported as context.

The `pipeline` case has sparse forward dependencies and local credit returns.
The `fan-in` case has denser predecessor sets, rational delays with mixed
denominators, and return credits to upstream stations. The same cases work
with zero rounds and with bounded prefixes up to the ordinary replay event
budget. Validation recomputes earliest firing times and tied causes, and
checks channel peaks, final inventory and all timeline points. Peak inventory
includes arrivals before any simultaneous consumption.

## Module map

| Module | Responsibility |
| --- | --- |
| `tokentempo/adjacency.py` | Stable channel incidence indexed by station and direction. |
| `tokentempo/aggregate.py` | Summarize how frequently each physical channel constrains a destination. |
| `tokentempo/aligned.py` | Compare exact event delays between two finite deployment replays. |
| `tokentempo/bottleneck.py` | Validate a concrete cycle witness independently from the cycle enumerator. |
| `tokentempo/buffers.py` | Audit channel inventory, counting arrivals before any simultaneous consumption. |
| `tokentempo/channels.py` | Named delayed dependence with initial available tokens. |
| `tokentempo/clock.py` | Rational time coordinates for exact cycle and replay comparisons. |
| `tokentempo/components.py` | Find strongly connected components before feedback-cycle analysis. |
| `tokentempo/conservation.py` | Check releases and firings against end-to-end inventory conservation. |
| `tokentempo/critical.py` | Classify channel slack on a proven periodic phase assignment. |
| `tokentempo/cycles.py` | Enumerate concrete feedback cycles with a strict edge-expansion budget. |
| `tokentempo/deadlines.py` | Check hard event deadlines against a complete finite replay. |
| `tokentempo/deadlock.py` | Return a genuine initial token-free cycle, excluding merely blocked dependants. |
| `tokentempo/event.py` | Record actual firing time and every co-critical incoming cause. |
| `tokentempo/event_budget.py` | Translate a fixed event budget to a complete prefix of the same network. |
| `tokentempo/event_window.py` | Extract events fired in a half-open physical time interval. |
| `tokentempo/history.py` | Published replay prefix with immutable per-event access. |
| `tokentempo/metrics.py` | Distinguish startup latency from observed cadence in the simulated horizon. |
| `tokentempo/model.py` | Directed timed event graph with immutable names and channel order. |
| `tokentempo/period.py` | Express the feedback lower bound as delay per aggregate token. |
| `tokentempo/periodic.py` | Generate exact steady-phase timestamps only from proven feasible periods. |
| `tokentempo/potentials.py` | Produce a verifiable max-plus feasibility certificate for a candidate period. |
| `tokentempo/predecessors.py` | Translate channel tokens into upstream round references. |
| `tokentempo/release.py` | Nondecreasing per-station release constraints in the external time domain. |
| `tokentempo/replay.py` | Compute the least feasible firing schedule by dependency order. |
| `tokentempo/scenario.py` | Apply explicit channel revisions without changing station identities. |
| `tokentempo/sensitivity.py` | Re-evaluate individual channel changes with a separate feasibility boundary. |
| `tokentempo/throughput.py` | Find a critical period with independent proof and partial lower bounds. |
| `tokentempo/trace.py` | Trace all tied causes or select one reproducible critical chain. |
| `tokentempo/verify.py` | Validate a replay and its causes against the independent recurrence. |
| `tokentempo/zero_delay.py` | Order same-round dependencies with Kahn's algorithm. |
| `tokentempo/ratio_oracle.py` | Bellman–Ford feasibility and a concrete positive-feedback witness. |
| `tokentempo/critical_region.py` | Identify all channels in period-attaining cycles from tight phase edges. |
| `tokentempo/ratio_period.py` | Certify maximum cycle ratio without enumerating feedback cycles. |
| `tokentempo/benchmark_cases.py` | Provide reproducible sparse and dense rational replay workloads. |
| `tokentempo/replay_audit.py` | Check complete history and inventory against an independent recurrence and token counts; `check_score_batch` bridges to score-record audit. |
| `tokentempo/benchmark.py` | Measure complete replay and inventory on reproducible workloads with output checks. |
| `tokentempo/score_batch.py` | 部分分数批次：到达记录/输出顺序/有限时槽/期限模型，分量最早槽位贪心求最小共享暂存容量与见证证书，到达先占后取的逐时刻占用，逐项立即饱和的分站累计与逐样本交付分数，重分片合并与集中核算一致性。 |
| `tokentempo/score_audit.py` | 独立核对实际执行记录：安排合法性、漏项/重复取用/未知身份、按实际时刻重算每次同刻峰值（含跨周期保留）、逐项饱和中间值与交付分数、独立最小容量复核、签名与结构化失败码。 |
| `tokentempo/score_replay.py` | 分数回放工作流的兼容门面，统一再导出求解、执行与核对 API。 |
| `tokentempo/score_cli.py` | `demo/run/solve/execute/audit/shard-check/legacy-check` 命令行；退出码 0/1/2 不可行/3 核对失败/4 分片不一致。 |
| `tests/test_score_batch.py` | 33 项测试：手工算例、120 组随机批次对枚举全安排暴力预言机、六类篡改检出、分片一致性、CLI 退出码与原回放回归。 |

## Offline XML replay journal

A `replay` document contains ordered `window` elements with a `first`
inclusive round and a `stop` exclusive round. The windows form a contiguous
prefix of the run. Each contains one `fire` per station per round and its
critical `cause` children. The `time` attribute uses an exact rational
string. An order or channel cause carries the upstream station and round.
The XML encoder writes UTF-8 and escapes station and channel names. Document
type declarations and mixed text are outside the journal format.

The auditor obtains the network and release clocks independently of the
journal. It checks the window coverage, recurrence and all equal-time
causes using the standard replay verifier. The verified window records
follow document order. The offline workflow publishes only after the
entire journal has passed. Syntax failures and contradictions in a
well-formed journal have separate exit codes.

## 部分分数批次的最小共享暂存容量与离线核对

批次清单按固定节拍到达。每项部分分数具有稳定身份、指定输出、精确到达
时刻（内部用 `Fraction` 精确坐标）、有符号整数值和非负占用字节数。每个
输出列出必须遵循的累加顺序（其全部项身份的排列；缺省为到达记录在该输出
上的子序列）、设备可执行的有限时间槽、本轮期限以及累加器的饱和界限
（`[lower, upper]`、对称 `limit` 或不限幅）。所有输出共用一个字节暂存池。

### 时序与容量语义

- 每个时间槽对同一输出至多处理一项；同一输出沿累加顺序分配的槽位严格
  递增，且槽位时刻不得早于该项到达、不得晚于输出期限。
- 同一时刻的事件按“先占空间再取用”结算：该时刻所有到达字节先计入占用
  峰值，随后才扣除该时刻槽位取用的项；因此在到达时刻即被取用的项仍计入
  该时刻峰值。
- 占用按项的闭区间 `[arrival, processed_slot]` 累计，暂存项可跨越任意
  周期边界保留；峰值取所有事件时刻到达后、取用前的占用最大值。

### 最小容量的精确求法与不可行判定

对每个输出沿规定顺序做分量最早贪心：第 `j` 项选择满足
`slot >= arrival_j`、`slot > previous_slot`、`slot <= deadline` 的最小
可用槽。归纳可知，对任何合法安排，贪心第 `j` 项槽位都不晚于该安排第
`j` 项槽位；于是贪心计划中每项的暂存区间都包含于任一其他合法计划的对应
区间，贪心扫描在每个时刻的共享占用都不大于任何合法安排，其峰值即全局
最小容量 `C*`。峰值时刻的见证项集合（闭区间覆盖该时刻的全部项）在任何
合法安排下都必须在该“到达先占”时刻占用相同字节，构成 `C*` 的下界证书：
任何更小容量都不存在满足全部到达、顺序、时槽与期限的安排。贪心在某项
无合法槽位或最早槽位超过期限时即判定整批不可行，并给出输出、项身份与
原因；CLI 以退出码 2 和中文“不可行”明确报告。

### 执行、饱和与分片一致

按所选安排实际分站累计：每输出从 0 开始，沿规定顺序逐项
`raw = acc + value`，随即按设备界限饱和
`acc = clamp(raw, lower, upper)`，并以原样本身份交付该项加完饱和后的
分数；记录同时保留 `acc_before/raw_sum/score/saturated/clamp` 与逐时刻
占用表和确定性签名。按输出整体划分分片时，各分片的调度与分数只依赖本
输出数据，合并后的共享峰值时间线与集中核算逐时刻、逐槽位、逐分数完全
一致；`reconcile` 与 `shard-check` 输出全部差异。

### 独立核对

`score_audit.audit_record` 独立取得清单、设备与所选安排（可接受
`Batch`/字典/JSON 文件、`BatchSolution`/Plan/安排映射/执行记录对象），
用独立的事件重扫与顺序饱和链核对实际记录：覆盖漏项、重复取用、未知
身份、实际时刻与安排偏离；按记录实际取用时刻重算每次峰值并与记录自报
时刻表逐点比对，专门检出同刻峰值低报；逐项重算中间加和、饱和方向与
交付分数；另用独立贪心给出最小容量复核最优性。任何不符都返回带稳定
代码（`RECORD_MISSING_ITEM`、`RECORD_DUPLICATE_ITEM`、
`PEAK_UNDERREPORTED`、`SATURATION_MISMATCH` 等）与中文说明的
`AuditReport(ok=False)`，CLI 以退出码 3 报告“核对失败”。无分数的普通
令牌回放仍由 `replay_audit.check` 按原递推与库存规则核对，
`score_cli legacy-check` 与既有 `demo`/`benchmark`/`journal` 工作流均
保持通过。
