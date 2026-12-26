# Reducing write pauses during FSM snapshots

Incremental snapshots paused Raft applies for **139.91 ms on average** in this
test. The SQLite checkpoint call and four explicit filesystem syncs accounted
for **98% of that time**. WAL compaction took only 2.16 ms.

The first optimization worth testing is to defer the durability work in
[`WALWriter.Close()`](snapshot/staging.go) until persistence, when Raft can
apply writes again. Moving the entire close off the write path could reduce the
mean pause to about **108 ms**, assuming other costs stay the same.

## Test window

During the five-minute test, the node handled approximately 12,456 HTTP
queries and 143 HTTP execute requests per second.

The node completed 34 incremental snapshots with no snapshot or persistence
failures. The `/metrics/samples` endpoint recorded the latest stage durations
every 10 seconds. Deduplicating by `store/num_snapshots` yielded **29 distinct
snapshot timings**. Five snapshots were superseded between samples. The
analysis excludes the earlier run and the subsequent restart.

## Where the write pause goes

The pause covers the full [`fsmSnapshot()`](store/store.go) call, including
subscriber synchronization, setup and deferred cleanup. The table uses
non-overlapping stages. Persistence and sink close happen after applies resume.

| Stage | Mean | Median | Maximum | Share of mean pause |
|---|---:|---:|---:|---:|
| SQLite checkpoint call | 85.12 ms | 83.33 ms | 174.45 ms | 60.84% |
| Raft directory sync | 20.42 ms | 19.48 ms | 32.43 ms | 14.60% |
| Staged WAL file sync | 16.37 ms | 16.12 ms | 25.87 ms | 11.70% |
| CRC32 sidecar sync | 14.46 ms | 14.84 ms | 32.26 ms | 10.33% |
| WAL compaction | 2.16 ms | 2.12 ms | 2.97 ms | 1.54% |
| Staging directory sync | 0.75 ms | 0.03 ms | 21.18 ms | 0.54% |
| All remaining work | 0.63 ms | 0.58 ms | 1.46 ms | 0.45% |
| **Total write pause** | **139.91 ms** | **135.58 ms** | **258.70 ms** | **100%** |

The slowest observed snapshot spent 174.45 ms inside SQLite and 63.83 ms
closing the staged WAL. The staging directory sync alone took 21.18 ms in
that snapshot, compared with a median of 0.025 ms.

## Optimization priorities

| Priority | Investigation | Potential reduction in mean pause |
|---|---|---:|
| 1 | Defer staged WAL and sidecar syncs to persistence | Up to ~32 ms |
| 2 | Revisit clean-snapshot fingerprint invalidation | Up to ~20 ms |
| 3 | Separate SQLite reader contention from disk I/O | Unknown |
| 4 | Overlap WAL compaction with checkpointing | Up to ~2 ms |

These estimates are upper bounds based on measured stage durations. The first
two stages together account for about 52 ms per snapshot. Any change must
preserve crash recovery and the chain of incremental snapshots.

### 1. Defer staged WAL durability work

`WALWriter.Close()` averaged **31.69 ms**, nearly 23% of the write pause.
Syncing the staged WAL and its CRC32 sidecar consumed 30.82 ms combined.
Writing the compacted frames averaged only 0.21 ms.

The key question is whether the staged files must already be durable when
`fsmSnapshot()` returns. A crash before snapshot installation already requires
recovery from the previous snapshot and the Raft log. Investigate whether
[`Persist()`](store/fsm.go) can perform the syncs after writes resume.

Before adopting this change, verify that the WAL and sidecar are durable
before the sink publishes the snapshot. Test crashes at each handoff, sync
failures, failed persistence, and release without a call to `Persist()`. A
retry must retain every required WAL or force a full snapshot.

### 2. Revisit fingerprint invalidation

Clearing the snapshot baseline averaged 20.49 ms. Syncing the Raft directory
after removing `clean_snapshot` accounted for 20.42 ms of that time.

The directory sync makes the marker deletion durable before checkpointing
changes the database. Any replacement must still prevent fast startup from
accepting a database that no longer matches the installed snapshot. Keep the
existing ordering until a replacement has passed crash-recovery tests.

### 3. Isolate the cost inside SQLite

The SQLite checkpoint call was the largest contributor to the pause. Its
duration had a Pearson correlation of **0.96** with the total pause across
the 29 observations.

SQLite reported zero busy errors and zero partial checkpoints. A successful
checkpoint can still spend time waiting for readers. The current timer
includes those waits, page movement and SQLite's internal filesystem syncs.

Repeat the same write workload with read traffic disabled. Keep the write
rate, WAL size, snapshot settings and storage comparable. Compare the SQLite
call duration and total pause across the two runs to estimate how much read
traffic contributes.

### 4. Deprioritize parallel compaction for this workload

The average source WAL was 5.22 MiB and the compacted WAL averaged 186 KiB.
Even perfect overlap would hide only about 2 ms of compaction per snapshot.

The earlier parallel checkpoint prototype also exposed a recovery risk. If
a passive checkpoint copies every frame and staging fails, the next write can
reset the WAL before those changes are captured. Handling that case safely
adds complexity for a potential saving of about 1.5% on this workload.
