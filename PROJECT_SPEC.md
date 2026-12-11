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

## Batch-scoped replay

Stations switch batch processing independently and rounds of an old batch
can arrive after a downstream station has opened a new batch.  A `Batch`
declares a key and its original sample inputs; the sample position is the
round number.  Each `StationInput` declares half-open `[open, close)` batch
windows that do not overlap at a station, a rational scoring rule
(`bias + sample_weight * sample + sum(weight * token score)`) and the preset
tokens the station starts with.

A token identity is `(channel, batch, round)`.  For a channel with `tokens`
initial tokens, destination round `i` consumes position `i`: a declared
preset token when `i < tokens`, otherwise the token emitted by source round
`i - tokens` at arrival `source time + delay`.  A round fires at the least
time that is inside its station window, no earlier than the last fired round
of the same batch at that station, and no earlier than any consumed token
arrives.  Equal-time arrival is usable; a token arriving before its own batch
opens waits, and no batch consumes another batch's tokens.

Batches are replayed independently, so an old token cannot drift into a new
batch.  A round is `missed` with `missing_token` when a required token or the
upstream producer does not exist, `late_token` when an input arrives at or
after `close`, and `window_closed` when the earliest feasible time reaches
`close` for other reasons.  A missed round advances nothing; the next round's
order bound is the last round that actually fired.  Every firing carries the
actual consumed tokens and the score computed from them.

`replay_batches(network, batches, stations, handoff=...)` walks rounds in
zero-token causal order, breaking only inter-station ties by the handoff
permutation.  `replay_central` instead decides all `(batch, station, round)`
nodes from one global event-time readiness queue.  Both produce equal
firings, misses, ledgers and deliveries; the central replay is the reference
for every handoff order.

Exit delivery is per sample identity `(exit station, batch, round)` with the
score and time, or an explicit miss reason.  The token ledger records every
identity once as `used` with its consumer or `void` with one of `late`,
`unused`, `no_window`, `no_round`.  The final reconciliation state assumes
all declared windows close at `close` and every emitted token arrives; it
includes the latest in-flight token.  `batch_audit.check` recomputes the
central replay, then independently re-derives firing times, scores and miss
reasons from the recorded tokens and reconciles channel, batch, token and
exit records.

## Module map

| Module | Responsibility |
| --- | --- |
| `tokentempo/adjacency.py` | Stable channel incidence indexed by station and direction. |
| `tokentempo/aggregate.py` | Summarize how frequently each physical channel constrains a destination. |
| `tokentempo/aligned.py` | Compare exact event delays between two finite deployment replays. |
| `tokentempo/bottleneck.py` | Validate a concrete cycle witness independently from the cycle enumerator. |
| `tokentempo/buffers.py` | Audit channel inventory, counting arrivals before any simultaneous consumption. |
| `tokentempo/batch_audit.py` | Reconcile batch firings, misses, token ledger, channels and exit delivery against the central replay. |
| `tokentempo/batch_central.py` | Reference batch replay in global event-time readiness order. |
| `tokentempo/batch_property.py` | Randomized checks that every station handoff matches the central replay. |
| `tokentempo/batch_replay.py` | Batch-scoped rounds with half-open windows, preset tokens and voided-token ledger. |
| `tokentempo/batches.py` | Batch inputs: original samples, station windows, scoring rules and preset tokens. |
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
