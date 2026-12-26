# Reducing write pauses during incremental snapshots

Raft stops calling `Apply()` while [`fsmSnapshot()`](store/store.go) runs. It
can resume applying writes during [`Persist()`](store/fsm.go). The goal is to
shorten that pause while preserving fast restart, keeping the live WAL small,
and retaining compact incremental snapshots.

Two changes are worth testing independently. A `FULL` checkpoint followed by
an immediate attempt to truncate can avoid a 250 ms wait for readers at the
latest state. Moving staged WAL finalization to `Persist()` shortened the
simulated pause by about 30–35% on a local SSD. The measurements below cover
different parts of the snapshot path and their savings cannot be added.

## Constraints

- The snapshot store must reconstruct exactly the state at the snapshot's
  Raft index before Raft can discard the corresponding log entries.
- Fast restart depends on the main SQLite file matching the newest snapshot.
  The [fingerprint](store/file_fingerprint.go) records its modification time,
  size, CRC32, index and term. Startup removes the live WAL and SHM files even
  when it skips restore. The binary backup path also relies on a checkpointed
  main file.
- If Raft skips persistence, the next incremental snapshot must include any
  changes already checkpointed out of the WAL. On process restart, rqlite
  discards the staging directory and relies on the snapshot store and Raft log.

See [DB checkpointing](db/DESIGN.md#checkpointing),
[Store snapshot orchestration](store/DESIGN.md#snapshot-orchestration),
[WAL staging](snapshot/DESIGN.md#wal-staging) and
[Taking control of the SQLite WAL](https://philipotoole.com/taking-control-of-the-sqlite-wal/).

## 1. Wait for a complete checkpoint, then try truncation without waiting

SQLite distinguishes copying committed pages into the main database from
making the WAL available for reuse. A reader at the latest state can allow
the first operation while preventing the second.

| Checkpoint mode | Waits for readers at older states | Waits for readers using the latest WAL state |
| --- | --- | --- |
| `PASSIVE` | No | No |
| `FULL` | Yes | No |
| `RESTART` | Yes | Yes |
| `TRUNCATE` | Yes | Yes |

The [SQLite checkpoint API](https://sqlite.org/c3ref/wal_checkpoint_v2.html)
documents these guarantees. A successful `FULL` checkpoint copies all frames
and syncs the database. Checkpoint mode and `PRAGMA synchronous` are separate
settings. Keep `synchronous=FULL` throughout both operations.

For incremental snapshots, change [CheckpointManager](db/checkpoint_manager.go)
to use the following sequence while writes are still excluded.

1. Compact the WAL and record its generation as today.
2. Request `FULL` with the current 250 ms busy timeout. If readers prevent
   complete backfill, preserve the existing retry behavior. Check for errors
   and valid frame counts before treating any result as complete.
3. After a successful `FULL`, save the frame count. On the same writer,
   disable the busy handler, try `TRUNCATE`, and restore the busy timeout.
4. On success, clear the reset watch. If truncation is busy after the complete
   checkpoint, arm [WALResetWatch](db/wal_reset_watch.go) with the saved salts
   and frame count. Handle other failures explicitly.

The driver already exposes `CheckpointFull`. The [connection wrapper](db/conn.go)
would need to accept it. Passing zero to [DB.CheckpointWithTimeout](db/db.go)
leaves the connection's existing timeout unchanged. Explicitly set the
[SQLite busy timeout](https://sqlite.org/c3ref/busy_timeout.html) to zero for
the truncation attempt. This removes lock retries. Disk I/O can still take time.

### Checkpoint experiment

Ten transactions updated the same 102 rows, producing 1,020 frames with
4,096-byte pages. A reader established its snapshot with a SELECT after
transaction five or ten and held it through the checkpoint. Each cell is the
median of six trials with alternating mode order. Times cover checkpoint calls
and the temporary busy timeout change.

| Reader | Current TRUNCATE | FULL then try TRUNCATE |
| --- | ---: | ---: |
| None | 63.34 ms | 64.18 ms |
| Latest state | 313.44 ms | 66.14 ms |
| Older state | 297.27 ms | 297.21 ms |

With a latest-state reader, both paths moved all frames and left the WAL in
place. The proposed sequence saved about 247 ms. The older reader prevented
complete backfill in both cases. For complete checkpoints, the experiment
also replayed a subsequent incremental change and compared the resulting
database byte for byte with the checkpointed source. The latest reader was
released either before or after the next write.

Under sustained read traffic, track WAL growth, generation changes and
repeated WAL-size snapshot triggers. An untruncated WAL can contain frames
already included in a snapshot. SQLite documents how [WAL resets change the
salts](https://www.sqlite.org/fileformat.html#walreset).

## 2. Finalize the staged WAL in Persist

Today [WALWriter.Close](snapshot/staging.go) writes and syncs the CRC32
sidecar, syncs and closes the staged WAL, and syncs its directory. This all
happens before `fsmSnapshot()` returns. The staged data must be durable
before the sink publishes the snapshot. Moving these syncs later would let
Raft resume applying writes while the staging work finishes.

| Phase | Current | Proposed |
| --- | --- | --- |
| `fsmSnapshot()` | Compact, checkpoint SQLite, finalize staged WAL | Compact, checkpoint SQLite, transfer ownership of the writer to the snapshot |
| `Persist()` | Send staging directory path to the sink and create fingerprint | Finalize staged WAL before sending the path, then follow the existing persistence path |
| `Release()` if persistence was skipped | Retain staged WAL | Finalize once and retain staged WAL for the next attempt |

[Raft guarantees Release even when it skips Persist](https://pkg.go.dev/github.com/hashicorp/raft@v1.8.0#FSM).
The snapshot must own cleanup after a successful checkpoint. In particular,
the current deferred `Cancel()` must not remove a writer handed to Raft.
If finalization fails after checkpointing, discard incomplete output and mark
the next snapshot as full. Coordinate with database swaps and restores so
that a late finalizer cannot attach old data to a new database.

### Staging experiment

Each cell is the median of 12 shuffled trials with a fresh WAL of about
4 MiB. The update workloads made one or ten passes over the same pages.
Small inserts wrote 120-byte payloads in separate transactions. All variants
used the unmodified checkpoint manager and the real staging writer.

| Workload | Current pause | Defer Close | Buffer compacted WAL in memory |
| --- | ---: | ---: | ---: |
| 1× reduction | 215.94 ms | 140.60 ms | 152.77 ms |
| 10× reduction | 119.53 ms | 82.00 ms | 80.03 ms |
| Small inserts | 109.68 ms | 77.35 ms | 80.36 ms |

Deferring only `Close()` gave similar results to buffering the entire compacted
WAL and avoided the extra memory requirement. Total elapsed time was similar.
At 10× reduction the median total was 119.53 ms today and 120.19 ms with
deferred close. All syncs still ran.

## 3. Explore partial checkpointing before a snapshot

One possibility is to establish a read transaction partway through a WAL,
wait for more commits, then attempt a background `PASSIVE` checkpoint on a
separate writable connection. The older reader limits checkpoint progress.
Release it before the usual foreground compaction and checkpoint.

[SQLite's WAL documentation](https://www.sqlite.org/wal.html) describes
reader end marks and partial checkpoint progress. The amount of work saved
depends on which pages subsequent writes modify. A partial checkpoint cannot
establish that the main file represents a particular Raft index.

This idea is untested. It would allow the main database to change before
snapshot capture, complicating fast restart, backup, modification tracking
and the single-writer connection policy. Defer it until those issues have
an explicit solution using documented SQLite behavior.

## Validation before adoption

The experiments used rqlite `c74afd3c`, go-sqlite3 v1.63.0 and ext4 on an
SSD. They ran outside Raft. The staging experiment timed the
deferred work sequentially after the simulated pause. It excluded concurrent
writes, CDC, sink publication and fingerprinting. Warmups validated the staged
checksums and verified replay against the source database.

Before adopting either change, measure write latency under concurrent reads
and writes on representative storage. Exercise skipped persistence, sync
failures, database replacement, and crashes between checkpoint, staging,
fingerprinting and sink publication. Verify that startup either reuses a
database matching the newest snapshot or restores it and replays subsequent
Raft entries exactly once.
