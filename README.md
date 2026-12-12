# Token Tempo

Token Tempo computes finite replay and periodic throughput for repeated event graphs. It supports analysis of pipelines with feedback dependencies, including initial inventory and startup delays.

## Run locally

Use Python **3.11.2**. The library uses the standard library and runs offline. Run commands from the repository root.

```sh
python3 --version
python3 -m compileall -q tokentempo
python3 -m tokentempo.demo replay
```

## Python example

```python
from tokentempo import Channel, Network, replay, throughput

network = Network(('encode', 'flush'), (
    Channel('forward', 'encode', 'flush', 3),
    Channel('reuse', 'flush', 'encode', 2, 2),
))
assert replay(network, 4).rounds == 4
print(throughput(network).period_floor)
```

## Workflows

| Command | Check |
| --- | --- |
| `python3 -m tokentempo.demo replay` | 事件时刻和可达关键链可独立重算 |
| `python3 -m tokentempo.demo throughput` | 5/2 的最小周期具有临界见证与合法相位 |
| `python3 -m tokentempo.demo deadlock` | 报告形成闭环的两条通道 |
| `python3 -m tokentempo.demo revisions` | 尾部时刻改善，移除令牌会被识别为死锁 |
| `python3 -m tokentempo.demo buffers` | 同一时刻先到后取且期末库存守恒 |
| `python3 -m tokentempo.demo limits` | 前缀保持可复算且未扫描时周期保持未定 |
| `python3 -m tokentempo.demo ratio` | 精确有理周期有可复算的相位证书，临界区域覆盖全部同周期反馈通道 |

## Replay and inventory benchmark

Run the full replay and inventory workflow on a sparse pipeline or a
high-fan-in graph with rational clocks and feedback credits:

```sh
python3 -m tokentempo.benchmark pipeline --rounds 120 --repeats 5
python3 -m tokentempo.benchmark fan-in --rounds 240 --repeats 7 --profile
python3 -m tokentempo.benchmark fan-in --rounds 240 --memory
```

The reports include every timing sample, phase medians, workload size,
interpreter details and an output signature. `--profile` runs a separate
profile and prints it to stderr. `--memory` reports peak resident memory in
a separate process invocation on macOS and Linux. Compare elapsed times on the same host and
interpreter using the same workload and round count.

See [PROJECT_SPEC.md](PROJECT_SPEC.md) for input contracts and limits.

## XML replay journal

Use the journal when a scheduler needs to export observed firing windows to
an offline auditor. Each verified record retains the firing times and every
tied critical cause. The auditor reads the complete document before issuing
any records. A trailing XML error or a replay inconsistency declines the
whole journal.

```sh
python3 -m tokentempo.journal_demo fan-in write --rounds 12 --window 4 > /tmp/tempo.xml
python3 -m tokentempo.journal_demo fan-in verify < /tmp/tempo.xml
```

Applications can use `journal_export.write_journal` and
`journal_check.inspect_journal` with a binary file-like object and an
existing network and release plan.

## Streaming window verification and batch handoff

`journal_stream.StreamVerifier` verifies a journal while bytes are still in
transit.  Each `feed(chunk)` accepts arbitrary byte boundaries — tags,
attribute values and split UTF-8 sequences are buffered by the incremental
XML parser — and complete `<window>` records are decoded as soon as their
closing tag arrives.  Windows may be delivered out of round order inside
the declared span; the session only confirms a window when the contiguous
causal history reaching it is complete and every firing time and the full
set of tied causes match the independent recurrence.  Confirmed windows are
delivered in round order through the `on_confirmed` callback or
`drain_confirmed()` / `confirmed_windows`.

```python
from tokentempo import Network, Channel, Release
from tokentempo.journal_stream import StreamVerifier

session = StreamVerifier(network, releases, rounds=12)   # declared span [0, 12)
for chunk in byte_chunks:          # any chunk sizes, even one byte at a time
    result = session.feed(chunk)   # result.confirmed are newly confirmed windows
    for window in result.confirmed:
        hand_to_caller(window)
session.finish()
session.raise_for_status()         # first classified failure, if any
session.require_complete()         # missing rounds over the declared span
```

The five failure classes are distinct exception types with stable `code`
values and Chinese categories: `TruncatedJournal` (`truncated`, 文档截断),
`JournalFormatError` (`format`, 格式错), `CoverageError` (`coverage`,
覆盖错: missing/duplicate/out-of-range rounds and station names),
`ContentContradiction` (`contradiction`, 内容矛盾: earliest `(round, station)`
in round then configured station order, with the expected rational time and
every tied cause), and `MissingBasis` (`missing_basis`, 缺依据).

`progress()` publishes a `Progress` snapshot keyed by batch, with per-round
received/confirmed station sets, the current pending-event count and the
high-water `peak_pending_events` (bounded by `station_count * span_rounds`).
Every complete accepted `(round, station)` identity is counted once from
acceptance until its window confirms or is voided; rejected records and
truncated partial windows are never counted.

### Batch cursor, archive prefix and takeover

A session can issue a stable handoff bundle carrying the `batch_id`, a
content digest of the network/release/span configuration, the confirmed
cursor, the archive prefix identity and coverage/digest, and at most
`max(1, max channel token count)` recent confirmed rounds inline — exactly the
round lookback the recurrence needs.  All older confirmed information stays
readable from the `ArchivePrefix` (per-window `read_window`).

```python
from tokentempo.journal_handoff import ArchivePrefix, HandoffRegistry, build_handoff, takeover

archive = ArchivePrefix.from_bytes('archive-prefix-001', prefix_journal_bytes)
registry = HandoffRegistry()
bundle = build_handoff(first_session, archive=archive, registry=registry)
json_blob = encode_handoff(bundle)          # stable, UTF-8 safe, process-ready

successor = takeover(decode_handoff(json_blob), network, releases,
                     archive=archive, registry=registry)
successor.feed(remaining_chunks)             # receive range is [cursor, span_stop)
successor.finish(); successor.raise_for_status(); successor.require_complete()
```

Wrong batch configuration, archive identity, archive coverage/digest or a
registry record mismatch raises `HandoffRejected`; the previous session and
its confirmed results remain valid.  The successor seeds the trusted prefix
history for recurrence but never re-emits old windows; windows at or before
the cursor are explicitly rejected as `before_cursor` coverage errors, and
half-windows the first end never confirmed are absent from the bundle.

The one-shot streaming wrapper `tokentempo.journal_stream.verify_stream`
feeds bytes or a binary file-like source and returns a `StreamResult`
equivalent to `inspect_journal`.  The legacy whole-file API is unchanged.

```sh
python3 -m tokentempo.journal_stream_demo verify --case pipeline --rounds 12 --byte < /tmp/tempo.xml
python3 -m tokentempo.journal_stream_demo handoff-demo --case pipeline \
    --rounds 12 --window 4 --handoff-rounds 8
# The same subcommands are available under the existing journal_demo entry:
python3 -m tokentempo.journal_demo pipeline stream --rounds 12 < /tmp/tempo.xml
python3 -m tokentempo.journal_demo pipeline handoff --bad batch
```

CLI exit codes separate the failure classes: `0` ok, `2` format, `3`
truncated, `4` coverage, `5` contradiction, `6` missing basis, `7` handoff
rejected.
