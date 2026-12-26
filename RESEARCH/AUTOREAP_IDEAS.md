# Speeding up snapshot autoreaping

**Try parallel CRC32C first if checksumming accounts for a significant share of autoreap time.** In a local benchmark with a 513 MiB database, four workers cut the median checksum stage from 132 ms to 71 ms. This approach preserves the existing sidecar format, SQLite durability settings, and reap recovery plan.

## Where the time goes

After a successful snapshot persist, the [background reaper](snapshot/store.go#L789) checks whether the snapshot count has reached the [default threshold of four](snapshot/store.go#L30). Three costs are worth measuring separately.

1. **Waiting for readers.** The autoreap timer starts before the reaper [acquires the exclusive write lock](snapshot/store.go#L810). A follower streaming a snapshot can increase the reported duration while the reaper waits.
2. **Checkpointing WALs.** The [plan executor](snapshot/plan/executor.go#L73) applies each WAL in order. For each one, [`db.CheckpointRemove`](db/state.go#L469) opens the database, sets `synchronous=FULL`, runs a truncating checkpoint, closes the database, and confirms the WAL is gone.
3. **Updating the database checksum.** After checkpointing, [`CalcCRC32`](snapshot/plan/executor.go#L171) reads the entire database and writes and syncs its checksum sidecar. A 10 GiB database with 1 MiB of changes still requires a 10 GiB read.

The total also includes scanning snapshots, preparing and persisting the [crash recovery plan](snapshot/DESIGN.md#crash-safety-plan-execute-pattern), updating metadata, and cleaning up directories. The first reap after startup can also pay for [one-time integrity verification](snapshot/store.go#L549) if it has not already run.

## Local benchmark

The benchmark exercised the background reaper with a 513 MiB SQLite database, one full snapshot, and three incremental snapshots. Each WAL updated a separate range of rows. There were no competing snapshot readers. The one-time verification had already run, and the benchmark used the [same setting as rqlited](cmd/rqlited/main.go#L493) to skip the optional SQLite integrity check after consolidation.

Each figure is the median of seven runs per configuration. The baseline and parallel checksum runs were interleaved. WAL sizes are totals across all three files.

| Stage | 3 MiB of WALs | 48 MiB of WALs |
| --- | ---: | ---: |
| Checkpointing | 120 ms | 653 ms |
| CRC32C calculation and sidecar update | 132 ms | 132 ms |
| **Total autoreap** | **305 ms** | **849 ms** |

The larger WALs made checkpointing the dominant cost. Checksum time stayed roughly constant because the database size stayed the same.

## 1. Parallelize CRC32C

The current [checksum implementation](internal/rsum/crc.go#L217) reads the file sequentially with `io.Copy`. A parallel implementation can divide the stable, checkpointed database into contiguous regions, calculate a CRC32C for each region concurrently, and combine them in file order using the exact length of each region. The result must match the sequential Castagnoli CRC32C byte for byte.

| Metric | Current | Four workers |
| --- | ---: | ---: |
| CRC32C calculation and sidecar update, both workloads | 132 ms | 71 ms |
| Total autoreap, 3 MiB of WALs | 305 ms | 248 ms |
| Total autoreap, 48 MiB of WALs | 849 ms | 698 ms |

The checksum stage improved by **46%**, saving about **60 ms** in both workloads. Checkpoint timings also varied, particularly for the larger WALs, so the checksum change alone cannot explain the full difference in total duration.

Keep the existing write lock, operation order, sidecar format, and sync points. Bound the worker count and use the sequential path for small files. Any read error or short read must fail the operation before the sidecar is published.

Parallel reads consume more CPU and memory bandwidth and still read every byte. Measure write latency and throughput under representative load before choosing a worker count. The same implementation could also accelerate [`createSnapshotFingerprint`](store/store.go#L3274), which checksums the live database separately.

The snapshot test suite passed with the temporary prototype. Its results matched the sequential checksum across different file sizes, including uneven splits. The benchmark also verified the sidecars and compared each consolidated database's checksum with the live database's checksum. These checks did not include crash injection or production load testing.

## 2. Investigate incremental CRC32C

For workloads that repeatedly update a small part of a large database, caching checksums could eliminate most of the database reread. With 1 MiB regions, a 10 GiB database needs only 40 KiB for the raw CRC32C values, plus bookkeeping.

1. Identify every database region that the pending checkpoints may change.
2. Run the existing SQLite checkpoints in order.
3. Recalculate checksums for the affected regions from the resulting database.
4. Combine all region checksums in file order and write the existing sidecar.

The main correctness challenge is proving which bytes stayed unchanged. The cache must account for database growth, truncation, changes to the final region's length, every page SQLite modifies, replacement of the full snapshot, and interrupted reaps. Fall back to a full scan whenever the cache or the affected regions are uncertain.

Reusing cached checksums also changes how unexpected modifications to untouched regions are detected. Resolve that integrity question before adopting this design. This approach has not been benchmarked.

## 3. Merging WALs before checkpointing

A separate prototype rewrote the three WALs into one valid SQLite WAL and checkpointed it once. The checkpoint itself ran faster, but writing and syncing the merged WAL consumed the savings.

| Total WAL volume | Current autoreap | Merged WAL prototype |
| --- | ---: | ---: |
| 3 MiB | 300 ms | 311 ms |
| 48 MiB | 784 ms | 1,198 ms |

These measurements came from separate runs, so the baseline differs slightly from the parallel checksum comparison. The prototype used a fixed-size database and disjoint updates. Workloads that repeatedly modify the same pages might benefit from compaction across WALs, but these results give little reason to prioritize straightforward merging.

## What to measure during a load test

Read the existing metrics from the node under test.

```bash
curl -sS http://localhost:4001/debug/vars | jq '{
  total_ms: .snapshot.auto_reap_duration_ms,
  execution_ms: .snapshot.reap_execute_duration_ms,
  checkpoint_ms: ."snapshot.plan".checkpoint_duration_ms,
  crc32_ms: ."snapshot.plan".calc_crc32_duration_ms,
  wals: .snapshot.reap_wals
}'
```

These gauges report the last recorded value for each stage. They can refer to different operations, especially when a reap skips checkpointing. Compare samples across several reaps.

- If checksum time is substantial, benchmark bounded parallel CRC32C under the same load.
- If checkpointing dominates, record WAL sizes, page overlap, and storage sync latency before changing how WALs are applied.
- If total time regularly exceeds [plan execution time](snapshot/store.go#L670) by a wide margin, add a timer around `BeginWriteBlocking`. The gap includes lock wait, verification, and plan preparation, so subtraction alone cannot isolate reader contention.
