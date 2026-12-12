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
| `tokentempo/journal_stream.py` | Incremental byte parser, out-of-order window session, contiguous causal confirmation, five-class failure taxonomy and pending-event peak accounting. |
| `tokentempo/journal_handoff.py` | Stable batch identity, cursor/handoff JSON bundle, archive prefix addressed by window, registry and validated takeover. |
| `tokentempo/journal_streaming.py` | One-import re-export of the streaming and handoff public API. |
| `tokentempo/journal_stream_demo.py` | Streaming verify and handoff walkthrough CLI with distinct exit codes. |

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

## Streaming XML journal and batch handoff

The streaming layer (`journal_stream`, `journal_handoff`) keeps the same
journal grammar and independent recurrence but removes the wait for EOF.

- A `StreamVerifier` is bound to one immutable `Network`, release mapping and
  declared span `[span_first, span_stop)`; the event capacity is
  `stations * span_rounds`. `feed(bytes)` drives a non-final expat parser so
  tags, attribute values and UTF-8 sequences may be split at arbitrary byte
  boundaries; completed `window` records are decoded as units. `submit_window`
  accepts a parsed window, mapping or single-window XML fragment for
  out-of-order delivery.
- Accepted windows are stored by round. Confirmation walks the contiguous
  boundary `cursor` from `span_first` (or the takeover cursor), recomputing
  each round in zero-delay topological order with an overlay of rounds inside
  the window. A window confirms only when every submitted time equals the
  least bound and the submitted cause set equals the full tied set; confirmed
  windows are emitted in round order via callback/queue. A mismatch raises
  `ContentContradiction` at the earliest `(round, station)` (round ascending,
  then configured station order) with `expected_time` and every expected
  cause; the offending window is voided and its events leave the pending set.
- Failure classes are distinct: `TruncatedJournal` (premature EOF / partial
  token or UTF-8), `JournalFormatError` (XML or schema/lexical violations),
  `CoverageError` (missing round/station, duplicate identity, unknown station,
  out-of-span or cursor-crossing ranges), `ContentContradiction`, and
  `MissingBasis` (recurrence history outside the confirmed/archive prefix).
  The strict `verify_stream` wrapper finishes the parser and then requires
  full span coverage; interactive sessions may reject and later accept a
  corrected resend.
- Pending accounting keys events by `(round, station)`: a complete coverage-
  valid window adds all its events once; confirmation or voiding removes
  them; duplicate deliveries and rejected records add nothing; partial parser
  windows never exist. `Progress` exposes per-batch/round/station receive
  and confirm sets, `pending_events`, `peak_pending_events` (high-water mark,
  never above capacity), status and the issue audit log; listeners receive
  snapshots.
- Handoff bundles (`Handoff`, JSON codec) bind `batch_id`, a canonical content
  digest of network/releases/span, the exclusive confirmed cursor, archive
  id/coverage/digest and at most `max(1, max channel tokens)` attached recent
  rounds. `ArchivePrefix` holds the confirmed original prefix and rereads
  windows by range/round; `HandoffRegistry` keeps batch records and archives
  in process. `takeover` recomputes the config digest, checks the registry
  record when shared, resolves and validates the archive identity/coverage/
  digest and verifies attached records against the archive, seeding the
  successor's recurrence store without re-emitting old windows. Any mismatch
  raises `HandoffRejected`; the issuing session and registry record are
  untouched and remain valid. The successor receive range is
  `[cursor, span_stop)`; windows at or before the cursor or outside the span
  are rejected with coverage problems and a corrected window may be sent
  after the gap is filled.
- The legacy `journal_check.inspect_journal` whole-file path and the existing
  `journal_demo write/verify` commands remain supported; `journal_stream_demo`
  and the `journal_demo stream/handoff` subcommands provide the streaming CLI
  with exit codes 2/3/4/5/6/7 for format/truncation/coverage/contradiction/
  missing-basis/handoff rejection.
