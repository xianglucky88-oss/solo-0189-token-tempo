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
| `tokentempo/replay_audit.py` | Check complete history and inventory against an independent recurrence and token counts. |
| `tokentempo/benchmark.py` | Measure complete replay and inventory on reproducible workloads with output checks. |
| `tokentempo/scoring.py` | Exact score intervals and robust early positive/negative judgement. |
| `tokentempo/availability.py` | Independent fault domains with exact rational availability. |
| `tokentempo/delivery.py` | First-copy delivery over enabled paths and per-sample decision moments. |
| `tokentempo/deployment.py` | Minimum-size candidate path search with a minimality proof. |
| `tokentempo/service.py` | Serve a real batch from observed path arrivals. |
| `tokentempo/audit.py` | Reconcile published categories and first moments against arrivals. |
| `tokentempo/batch_cases.py` | Reproducible calibrated batch, paths and fault domains. |
| `tokentempo/batch_cli.py` | JSON planning, probability and service/audit commands. |
| `tokentempo/batch_demo.py` | Demonstrate planning, unreachable report and service audit offline. |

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

## Early classification of calibrated batches

A batch is a set of samples that share one threshold. Each sample carries score
components with a declared lower and upper bound and, once measured, an exact
value. A component may be carried by several delivery paths. Enabling a path
from the candidate list costs one item; a component is delivered by the
earliest enabled path that is available for the whole batch, at the item's
release moment plus that path's delay, and only the first received copy counts.
Releases keep the ordinary per-station round convention, so an item's release
moment is `Release.at(index)`.

A sample is classified from the components delivered so far. Undelivered
components may take any value inside their declared intervals. The class is
positive when the smallest consistent total reaches the threshold and negative
when the largest consistent total is strictly below it; any overlap leaves the
sample undecided. A class may be delivered early only when no assignment of the
remaining intervals can change it. In particular a sample can be decidable at
its release moment, before any component arrives.

Fault domains group paths that fail together: every path in a domain is
available for the whole batch or unavailable for the whole batch, and each
domain fails independently with a given rational probability. The whole-batch
on-time probability is the exact sum, over failure combinations, of the modes
in which every sample is decided by its deadline. Enabling paths never changes
the sample deadlines.

The planner reports a candidate list whose whole-batch probability reaches the
required threshold and whose size is minimal: subsets are tried in increasing
size, and every strictly smaller candidate list is reported with its exact
probability below the threshold. If no list reaches the threshold, the planner
reports the batch as unreachable together with the exact probability of
enabling every candidate. The service pass replaces modelled arrivals with an
actual arrival record and reports each sample's category and first deliverable
moment; samples that are never decided are listed separately from samples
decided after their deadline.

The after-action audit receives the input list, the actual enabled list and the
raw per-path arrivals independently. It recomputes every category and first
moment and flags a correct category whose first moment was reported early or
late, a wrong category, a decidable sample that was never published, and an
overdue-undecided sample kept apart from a decidable one that was skipped. The
existing firing-deadline replay check remains available unchanged for reviews
that only compare scheduled fire times.

For on-call review the arrival audit also runs the ordinary firing-deadline
replay check on the same samples: each calibrated sample is pinned to its
`(station, round)` label and resolved deadline, and `deadlines.violations`
reports any sample whose actual firing time exceeded that deadline. The full
reconciliation accepts a batch only when that replay check and the
arrival-based findings both pass. A reviewer that only needs the scheduled fire
times can call the replay check on its own.
