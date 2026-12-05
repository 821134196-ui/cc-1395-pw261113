# Switchable, resumable stable external sort

A small but complete external merge sort whose **merge operator can switch
strategy mid-flight** and whose **progress survives interruption, memory-shrink
notifications, and downstream pauses** — without ever changing the stable order
between equal keys.

No dependencies beyond the Python 3.11 standard library. Tests use `unittest`.

## What "stable" means here

A record is `(key, seq, payload)`, where `seq` is the original arrival order.
The only ordering is the total order

```
(key, seq)
```

`seq` is unique, so this is a **total** order: no two live records can tie.
Stability is therefore a property of the data, not of which cursor/buffer
happened to be visited first. `payload` is never compared. Every run on disk,
every merge head, and the reference check all use this one key function
(`external_sort/record.py: stable_key`).

## The interruption problem

Two events can happen *while a merge is running*:

1. **an upstream memory-shrink notification** — the merge must drop heads it
   already opened, possibly below the current fan-in;
2. **a downstream pause** — a consumer stops reading the output part-way.

Both are honoured only at **safe points**, i.e. between emitted records. The
operator is written so that at every safe point it can stop, persist, release
all open cursors, and later resume producing the *same bytes*.

### Why the order cannot change

At a safe point, the emitted prefix of the current group is durable and
fsynced as a sorted run. Every record still unconsumed lives in a source run
whose next-record offset (`cursor`) is recorded. Those source tails are all
*greater* than the prefix in the total order. Regrouping is associative, so

```
prefix ++ merge(tails)  ==  the suffix of the original stream
```

for any mode, fan-in, or interruption point. Switching from k-way to two-way,
shrinking fan-in mid-group, or pausing and reloading all yield the identical
`(key, seq)` sequence.

## Progress model

Everything needed to resume is in `Plan` (`external_sort/state.py`):

| field | meaning |
|---|---|
| `pending` | complete runs not yet assigned to a group |
| `active` | source runs of the group being merged; each `RunDescriptor.cursor` is the byte offset of its next unconsumed record |
| `target` | the file being appended to, its durable prefix `(bytes, records)`, and whether it is the caller's final output |
| `finished` | groups finished this pass |
| `output_path` / `output_records` / `completed` | set when the whole sort is done |
| `mode` / `fan_in` | the *current* strategy, persisted so a reload notices switches |

The journal (`state.json`) is replaced atomically: write temp file → fsync →
rename → fsync directory (`state.atomic_write_json`). It is advanced **only
after** the target file is fsynced to the byte count it names, so a crash never
lets the journal promise bytes that didn't reach disk.

On resume the target is truncated back to `target.bytes`, discarding any tail
written after the last fsync.

### Run generation vs. merge

`RunGenerator` (`external_sort/rungenerator.py`) produces sorted runs with two
policies:

* **edge-triggered** — buffer up to `budget_records`, spill only when full;
* **pointwise / flush-early** — spill at a fixed record interval regardless of
  the current budget.

`on_memory_reduced(new_budget)` models the upstream notification: if the
current buffer already exceeds the new budget it is spilled first, then the
smaller budget governs only records not yet read — nothing buffered is lost.

## Reconfiguration

`MergeOperator` (`external_sort/merge.py`) merges runs in groups of size
`2` (two-way) or `fan_in` (k-way). Mid-group it can:

* adopt a new mode/fan-in if the new fan-in still covers the open heads;
* otherwise `_reconfigure`: fsync the emitted prefix, close it as a complete
  run, push every remaining source tail **plus the already-queued pending
  runs** back onto the queue, and apply the new strategy to future groups.

The final group writes directly to `output_path`, so a downstream consumer can
read the durable prefix while paused and continue from the same byte offset
after resume — the pause never rewrites what was already read.

## I/O accounting and peak measurement

The user asked to compare **peak occupancy** and **read/write counts** between
flushing early and flushing after memory pressure, on the same data.

`IOMeter` counts physical data-file operations: read calls, write calls
(one per record append), fsyncs, records/bytes moved, files created/deleted,
and journal writes. `PeakMeter` tracks the maximum simultaneously-buffered
records and payload bytes (generator buffer + one head per open cursor).

### Benchmark

`scripts/bench.py` runs three policies over identical input and verifies all
three outputs match the reference total order exactly.

```
python3 scripts/bench.py --n 60000 --keys 4000 --small-budget 300 --out bench.json
```

Same 60,000 records, k-way fan-in 8, small budget = 300 records:

| case | runs | merge passes | **peak buffered records** | peak bytes | gen writes | total reads | total writes | fsyncs |
|---|---|---|---|---|---|---|---|---|
| `edge-tight` (spill only when full, 300 budget) | 200 | 3 | **300** | **13 KB** | 60,000 | 177,600 | 237,600 | 229 |
| `shrink-midstream` (20k budget, shrunk to 300 at 25% input) | 151 | 3 | **15,000** | **630 KB** | 60,000 | 180,000 | 240,000 | 174 |
| `flush-early` (20k budget, spill every 300) | 200 | 3 | **300** | **13 KB** | 60,000 | 177,600 | 237,600 | 229 |

Reading:
* **Flushing early keeps peak ~50× lower** (300 vs 15,000 records) *despite a
  budget 66× larger*. The memory ceiling is set by *when you spill*, not by the
  budget the host happens to advertise.
* **By the time the shrink notification lands, 15,000 records are resident.**
  That is exactly the "merge until half-way, then told memory is tight"
  failure the operator is designed to survive; the `shrink-midstream` row shows
  the cost of not flushing early.
* **Extra runs do not translate into extra record I/O here.** All three cases
  move the same records through the same number of merge passes (3), so the
  record read/write totals are within ~1% (177.6k vs 180k reads). What early
  flushing *does* add is per-run overhead: more files created/deleted and more
  fsyncs (229 vs 174 in this case), because each small run is flushed
  separately. At a larger input (200k records, 2k budget) the story is the same:
  peak 2,000 vs 50,000 records, identical 600k reads / 800k writes.

So the honest trade: **flush-early buys a large, predictable memory ceiling at
the price of more files and fsyncs, not more data I/O.** Edge-triggered-with-a-
big-budget-and-a-late-shrink uses the least fsyncs but has the worst peak.

Peak *bytes* track the payload, so a record's cost is counted as what it
actually occupies, not just its slot.

## Layout

```
external_sort/
  record.py        Record type, encoding, the (key, seq) total order
  meters.py        IOMeter and PeakMeter
  state.py         RunDescriptor, TargetState, Plan, atomic journal
  runs.py          RunStore (reclamation), RunWriter, resumable RunCursor
  rungenerator.py  edge-triggered / pointwise spill + memory-shrink hook
  merge.py         MergeOperator: k-way / two-way, reconfig, interrupt/pause
  sorter.py        SortJob: generate -> merge -> offset-resumable output reader
tests/
  test_ordering.py     total order, duplicates, payload ignored, modes agree
  test_resume.py       interrupts, pauses, byte-offset resume, journal reload
  test_reconfigure.py  mid-group shrink, mode switch, final-group shrink
  test_crash.py        torn tail discarded, truncated run reads as EOF
  test_generator.py    spill policies and the shrink notification
scripts/
  bench.py         peak / I/O comparison on identical data
```

Run the suite:

```
python3 -m unittest discover -s tests -t .
```
