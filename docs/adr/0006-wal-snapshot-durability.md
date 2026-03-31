# ADR-006: WAL and Snapshot Durability

**Status:** Accepted  
**Date:** 2026-03-31  
**Author:** Taleh Ibrahimli  

---

## Context

The current WAL implementation is a single append-only file that grows indefinitely.
The snapshot mechanism writes a full balance dump on a timer. Both have correctness
and operational problems that must be addressed before a public Docker release.

**Current WAL problems:**

- Single file grows indefinitely — recovery must scan the entire file on restart
- No file-level integrity check — silent corruption goes undetected
- No per-transaction CRC — a flipped bit in a `TxAmount` produces wrong balances silently
- No format versioning — format changes have no detection mechanism
- No segment boundary markers — replay has no structural anchors

**Current snapshot problems:**

- Timer-based trigger — arbitrary relationship between snapshot and WAL position
- Full balance dump every time — at 50M accounts this is 400MB uncompressed
- No integrity check — corrupt snapshot loads silently, produces wrong balances
- Single file — no history, no ability to recover from a bad snapshot write
- Atomic write (tmp → rename) already implemented — good, kept as-is

**Financial ledger requirement:**

A financial ledger must refuse to operate on corrupt data. Silent corruption is worse
than a crash. Every read from disk must be verified before being applied to in-memory
state.

---

## Decision

### WAL: segmented files with two-level integrity

Replace the single WAL file with fixed-size segments. Each segment has a header record,
per-transaction CRC, and a sealed record. A sidecar `.crc` file provides file-level
integrity for sealed segments.

### Snapshot: sparse, compressed, seal-triggered

Replace the timer-based full snapshot with a seal-triggered sparse compressed snapshot.
Snapshots are written as part of the WAL sealing sequence, not on a separate timer.

### Communication: in-band via WAL queue

The checkpoint trigger travels through the existing WAL → Snapshot queue as a
`WalEntry::SegmentSealed` record. No new channels, no shared atomics between stages.

---

## WAL Design

### Segmented files

The WAL is divided into fixed-size segment files. All files live flat in the data
directory — no subdirectories:

```
data/
  wal_000001.bin          ← sealed segment
  wal_000001.crc          ← file-level CRC sidecar
  snapshot_000001.bin     ← snapshot (if taken at this seal)
  snapshot_000001.crc
  wal_000002.bin
  wal_000002.crc
  wal_000003.bin          ← no snapshot (frequency not reached)
  wal_000003.crc
  wal_000004.bin
  wal_000004.crc
  snapshot_000004.bin     ← snapshot (frequency: every 4 seals)
  snapshot_000004.crc
  wal.bin                 ← current active segment, max wal_segment_size_mb
```

The active segment is `wal.bin` — no numeric suffix until sealed. Sealed segments
are renamed to `wal_NNNNNN.bin`. The distinction between active and sealed is the
filename — `wal.bin` is always the current active segment, `wal_NNNNNN.bin` files
are always sealed and immutable.

No snapshot file for the active segment — snapshots are only written at seal time.
The in-memory `Vec<AtomicI64>` balance cache is the only active balance state. It
is rebuilt from the latest snapshot + WAL replay on every restart.

### Segment size

Default: **64MB**. Configurable via `LedgerConfig.wal_segment_size_mb`.

At 38 bytes per record and 5M records/s, a new segment is created approximately
every 340ms at peak load. At 100K records/s (sustained), approximately every 4 seconds.

### Two new WalEntry variants

```rust
pub enum WalEntry {
    Metadata(TxMetadata),           // existing
    Entry(TxEntry),                 // existing
    SegmentHeader(SegmentHeader),   // new — first record in every segment
    SegmentSealed(SegmentSealed),   // new — last record before rotation
}
```

**SegmentHeader** — written as the first record of every new segment:

```rust
pub struct SegmentHeader {
    pub magic:      u32,   // 0x524F4441 — "RODA"
    pub version:    u8,    // WAL format version, currently 1
    pub segment_id: u32,   // monotonic, must match filename
    pub first_tx_id: u64,  // first transaction in this segment
    pub _pad:       [u8; 15],
}                          // 32 bytes
```

Validates that the right file is being read. Catches wrong-file errors before any
records are replayed. `segment_id` must match the numeric suffix in the filename —
mismatch means the file was renamed or misplaced.

**SegmentSealed** — written as the last record before rotation:

```rust
pub struct SegmentSealed {
    pub segment_id:   u32,   // must match SegmentHeader.segment_id
    pub last_tx_id:   u64,   // last committed transaction in this segment
    pub record_count: u64,   // total records including header and sealed records
    pub file_crc32c:  u32,   // CRC32C of entire segment file up to this point
    pub _pad:         [u8; 12],
}                            // 32 bytes
```

Downstream stages receive `SegmentSealed` via the normal WAL queue. `SnapshotStorer`
uses it as the checkpoint trigger — no out-of-band signalling needed.

### Per-transaction CRC32C

CRC is computed in the **Transactor** — the only stage that has both `TxMetadata` and
all `TxEntry` records simultaneously. CRC covers the complete logical transaction:
`TxMetadata` fields (excluding the `crc32c` field itself) + all `TxEntry` records.

`TxMetadata` gains a `crc32c` field using 4 bytes of existing padding:

```rust
#[repr(C)]
pub struct TxMetadata {
    pub tx_id:       u64,        // 8
    pub timestamp:   u64,        // 8
    pub user_ref:    u64,        // 8
    pub entry_count: u8,         // 1
    pub fail_reason: FailReason, // 1
    pub _pad:        [u8; 2],    // 2  (reduced from 6)
    pub crc32c:      u32,        // 4  ← NEW
}                                // 32 bytes total — unchanged
```

**Why CRC32C over CRC32:**
CRC32C (Castagnoli) is hardware-accelerated on all modern CPUs (SSE4.2 on x86,
ARM CRC extension). Same cost as CRC32, better error detection. Standard for storage
systems — PostgreSQL, TigerBeetle, RocksDB, iSCSI all use CRC32C.

```toml
crc32c = "0.6"   # uses hardware instruction when available, pure Rust fallback
```

**Transactor must buffer before writing CRC:**
The Transactor already buffers `Vec<TxEntry>` before pushing to the WAL queue
(existing behaviour). CRC computation happens after all entries are produced,
before any records are pushed. No new buffering required.

### File-level CRC sidecar

Each sealed segment has a companion `.crc` file:

```
wal_000004.crc:
  [crc32c: 4 bytes]   ← CRC32C of entire wal_000004.bin
  [size:   8 bytes]   ← expected file size in bytes
  [magic:  4 bytes]   ← 0x524F4441
                      = 16 bytes
```

Written and fsynced before the segment is renamed from `wal.bin` to
`wal_000004.bin`. If the `.crc` file is missing for a sealed segment, the
segment is treated as suspect — verify via full scan or reject.

The `size` field catches truncation independently of CRC — if file size does not
match, the file is corrupt even if CRC somehow passes.

### WAL sealing sequence

```
wal.bin reaches wal_segment_size_mb:
  1. Write WalEntry::SegmentSealed to outbound queue
     (includes file_crc32c computed over all bytes written so far)
  2. fsync wal.bin
  3. Write wal.crc (crc32c + size)
  4. fsync wal.crc
  5. Rename wal.bin  → wal_000004.bin
  6. Rename wal.crc  → wal_000004.crc
  7. Create fresh wal.bin
  8. Write WalEntry::SegmentHeader to new segment
```

Steps 5 and 6 are atomic POSIX renames. Either the old or new file is visible,
never a partial state.

### WAL replay on recovery

```
1. Scan data/ for highest numbered snapshot_NNNN.bin
2. Verify snapshot_NNNN.crc
3. Load snapshot_NNNN.bin → restore balance state
4. Find all wal_MMMM.bin where MMMM > NNNN (segments since snapshot)
5. For each segment:
     a. Verify wal_MMMM.crc (file-level integrity)
     b. Read SegmentHeader → validate magic, version, segment_id
     c. Replay TxMetadata + TxEntry records:
          verify per-transaction CRC32C
          on mismatch → stop replay, do not apply further records
     d. Read SegmentSealed → validate record_count
6. Replay wal.bin (active segment — no .crc file)
     Read SegmentHeader → validate
     Replay records with per-transaction CRC verification
     Stop at first CRC mismatch or unexpected EOF
7. Resume normal operation
```

**Corruption handling — never silent, never skip:**

```
File CRC mismatch    → reject entire segment, stop replay, report offset
Per-tx CRC mismatch  → stop replay at this transaction, report tx_id
Missing .crc file    → warn, attempt record-level verification only
Wrong segment_id     → reject immediately, wrong file in directory
Unexpected EOF       → stop replay, treat as end of valid data
```

---

## Snapshot Design

### Sparse + LZ4 compressed

Snapshots skip zero-balance accounts (already partially implemented in
`save_snapshot()`). At 50M accounts with 1M active, this reduces snapshot size
from 400MB to ~16MB before compression. LZ4 compression provides an additional
3-4x reduction.

```
50M accounts, 1M  active:  16MB  → ~4MB  compressed
50M accounts, 10M active:  160MB → ~40MB compressed
50M accounts, 50M active:  400MB → ~100MB compressed
```

```toml
lz4_flex = "0.11"   # pure Rust, no C dependency
```

### Seal-triggered, configurable frequency

Snapshots are triggered by `WalEntry::SegmentSealed`, not by a timer.
`SnapshotStorer` receives the sealed record through the normal WAL → Snapshot queue,
unparks, and writes a checkpoint if `segment_id % snapshot_frequency == 0`.

```rust
pub struct LedgerConfig {
    pub wal_segment_size_mb:  u64,   // default: 64
    pub snapshot_frequency:   u32,   // default: 4  (every N WAL seals)
    pub snapshot_compression: bool,  // default: true (LZ4)
}
```

**What snapshot_frequency means:**

```
frequency: 1  → snapshot every seal      → max replay = 1 × 64MB = 64MB
frequency: 4  → snapshot every 4 seals   → max replay = 4 × 64MB = 256MB  ← default
frequency: 10 → snapshot every 10 seals  → max replay = 10 × 64MB = 640MB
frequency: 0  → never snapshot           → full WAL replay on recovery
```

Default recovery replay: **256MB** at sequential read speed (~1-2GB/s) = ~130-250ms.

### Snapshot file format

```
snapshot_000004.bin:
  [magic:         4 bytes]   ← 0x534E4150 "SNAP"
  [version:       1 byte ]   ← snapshot format version, currently 1
  [segment_id:    4 bytes]   ← WAL segment this snapshot corresponds to
  [last_tx_id:    8 bytes]   ← last transaction included in this snapshot
  [account_count: 8 bytes]   ← number of non-zero balance accounts
  [compressed:    1 byte ]   ← 1 if LZ4 compressed, 0 if raw
  [_pad:          6 bytes]
  [data_crc32c:   4 bytes]   ← CRC32C of balance records (after decompression)
                             = 36 byte header
  [balance records: account_count × 16 bytes, LZ4 compressed if enabled]
    [account_id: 8 bytes][balance: 8 bytes]
    sorted by account_id
```

Sorted by `account_id` — enables binary search for future point-in-time queries.

### Snapshot sidecar CRC

```
snapshot_000004.crc:
  [crc32c: 4 bytes]   ← CRC32C of entire snapshot_000004.bin
  [size:   8 bytes]   ← expected file size
  [magic:  4 bytes]   ← 0x534E4150
                      = 16 bytes
```

### Snapshot write sequence

Triggered when SnapshotStorer receives `WalEntry::SegmentSealed` and
`segment_id % snapshot_frequency == 0`:

```
1. Collect all non-zero balances from Vec<AtomicI64>
2. Sort by account_id
3. LZ4 compress if enabled
4. Compute data_crc32c
5. Write header + compressed data to snapshot.bin.tmp
6. fsync snapshot.bin.tmp
7. Compute file CRC32C
8. Write snapshot.crc.tmp (crc32c + size)
9. fsync snapshot.crc.tmp
10. Rename snapshot.bin.tmp → snapshot_000004.bin
11. Rename snapshot.crc.tmp → snapshot_000004.crc
```

Both renames are atomic. Either old or new snapshot is visible, never partial.

### Snapshot restore on recovery

```
1. Verify snapshot_NNNN.crc (file-level)
2. Read header → validate magic, version
3. Verify data_crc32c (data-level, after decompression)
4. Load balances into Vec<AtomicI64>
5. Record last_tx_id and segment_id for WAL replay start point

On any verification failure:
  → do not use this snapshot
  → try previous snapshot (NNNN-1, NNNN-2...)
  → if no valid snapshot found → full WAL replay from segment 1
  → never silently load corrupt balances
```

---

## Storage Layout Summary

```
data/
  wal_000001.bin
  wal_000001.crc
  wal_000002.bin
  wal_000002.crc
  wal_000003.bin
  wal_000003.crc
  wal_000004.bin
  wal_000004.crc
  snapshot_000004.bin     ← every 4 seals (default)
  snapshot_000004.crc
  wal_000005.bin
  wal_000005.crc
  ...
  wal.bin                 ← current active segment, 0-64MB
```

**No active snapshot file.** The in-memory `Vec<AtomicI64>` is the active balance
state. It is rebuilt on every restart from the latest snapshot + WAL replay.
The snapshot files are the durable truth. The active segment is always `wal.bin` —
distinguished from sealed segments by the absence of a numeric suffix.

---

## Checkpoint Communication

`SnapshotStorer` is unparked by the `WalEntry::SegmentSealed` record flowing through
the existing WAL → Snapshot queue. No new communication channel, no shared atomics
between WAL and Snapshot stages.

```
WalRunner:
  pushes WalEntry::SegmentSealed to outbound queue

SnapshotRunner:
  receives SegmentSealed via normal queue processing
  updates last_processed_transaction_id
  calls pressure.on_work() → unparks SnapshotStorer

SnapshotStorer:
  wakes on unpark
  checks: segment_id % snapshot_frequency == 0?
    yes → write checkpoint
    no  → go back to park
```

SnapshotStorer is parked between checkpoints. It only wakes when a segment is sealed,
and only does work every `snapshot_frequency` seals. Idle CPU for SnapshotStorer
between checkpoints is zero.

---

## Archival and Cleanup

This design explicitly supports data archival and space reclamation. The flat file
layout and numbered naming make it trivial to identify and move files without any
coordination with the running ledger.

### What actually matters for recovery

Only three things are required to recover to the latest state:

```
snapshot_NNNN.bin + snapshot_NNNN.crc   ← latest snapshot (highest NNNN with a snapshot)
wal_NNNN.bin      + wal_NNNN.crc        ← WAL segment paired with that snapshot
wal.bin                                  ← current active segment
```

Everything else — all prior WAL segments, all prior snapshots, all prior `.crc`
files — is fully covered by the latest snapshot and can be archived or deleted
at any time without affecting correctness.

### Example

With `snapshot_frequency: 4`, snapshot is taken every 4 WAL seals:

```
data/
  wal_000001.bin  wal_000001.crc     ← covered by snapshot_000004, safe to archive
  wal_000002.bin  wal_000002.crc     ← covered by snapshot_000004, safe to archive
  wal_000003.bin  wal_000003.crc     ← covered by snapshot_000004, safe to archive
  wal_000004.bin  wal_000004.crc     ← paired with snapshot_000004, keep
  snapshot_000004.bin  snapshot_000004.crc  ← latest snapshot, keep
  wal_000005.bin  wal_000005.crc     ← since snapshot, needed for recovery, keep
  wal_000006.bin  wal_000006.crc     ← since snapshot, needed for recovery, keep
  wal_000007.bin  wal_000007.crc     ← since snapshot, needed for recovery, keep
  wal.bin                            ← active, keep
```

Everything numbered 000003 and below is archivable immediately. The next snapshot
will be `snapshot_000008.bin` — at that point `wal_000005` through `wal_000007`
also become archivable.

### Archival is safe at any time

Sealed files (`wal_NNNNNN.bin`) are immutable once named. They can be moved to cold
storage, compressed, or deleted without stopping the ledger, acquiring any lock, or
coordinating with any pipeline stage. The running ledger never reads past segments
during normal operation — only during recovery startup.

### Space reclamation rule

```
Keep:    latest snapshot_NNNN pair
         + wal_NNNN pair (same NNNN as snapshot)
         + all wal segments after NNNN
         + wal.bin (active)

Archive: everything before the latest snapshot pair
```

Simple enough to apply manually or automate with a cron job. Automatic cleanup
within the ledger is a future concern — v1 leaves the decision to the operator.

---

## Consequences

### Positive

- WAL replay bounded by `snapshot_frequency × wal_segment_size_mb` — predictable
  recovery time regardless of total WAL history
- Per-transaction CRC32C catches bit rot before it corrupts balances
- File-level CRC catches full-file corruption and truncation
- SegmentHeader catches wrong-file errors immediately on replay
- Sparse + LZ4 snapshot keeps checkpoint size proportional to active accounts,
  not max_accounts
- Seal-triggered snapshot has unambiguous relationship to WAL position
- SnapshotStorer is idle between checkpoints — zero CPU when not checkpointing
- In-band checkpoint trigger via SegmentSealed keeps pipeline communication model clean
- Configurable segment size, frequency, compression — tunable per deployment
- No active snapshot file — eliminates the paradox of "active" state on disk

### Negative

- TxMetadata format change — `_pad` reduced from 6 to 2 bytes for CRC field
  Breaking change for any existing WAL files
- SegmentHeader and SegmentSealed add two new WalEntry variants — small code change
  across WAL reader, WAL writer, Snapshot, replay path
- Snapshot write blocks SnapshotStorer thread for duration of write
  At 50M active accounts: ~100MB compressed / LZ4 write speed ≈ acceptable
- Two new crate dependencies: `crc32c`, `lz4_flex`
- Segment rotation adds filesystem operations (rename, create) at seal time
  Bounded cost, happens at most every 340ms at peak load

### Neutral

- Recovery always replays wal.bin (active segment) — bounded by wal_segment_size_mb
- Existing `save_snapshot()` zero-balance filtering kept and extended
- Existing tmp → rename atomic write pattern kept
- `snapshot_interval` config field removed — replaced by `snapshot_frequency`

---

## Alternatives Considered

**Per-record CRC instead of per-transaction CRC**
Rejected — CRC per `TxEntry` individually does not verify that entries belong to
the correct transaction. Per-transaction CRC covers the complete logical unit.
Also, computing CRC in Transactor (which already has all entries) is cleaner than
computing it in WalStorer (which sees entries one at a time).

**Inline block headers instead of per-record CRC**
Evaluated — block headers require seeking backwards to write CRC after records are
written, breaking append-only. Per-record/per-transaction CRC is computed forward
and appended. Append-only preserved.

**Single WAL file with truncation**
Rejected — unbounded recovery time. A single file that has grown to 10GB requires
scanning 10GB on every restart. Segmented files with snapshots bound recovery to
a predictable maximum.

**Timer-based snapshot (existing)**
Rejected — arbitrary relationship between snapshot position and WAL content.
Seal-triggered snapshot has an exact, unambiguous relationship: the snapshot
reflects exactly the state at WAL segment boundary.

**Delta snapshots (only changed accounts)**
Evaluated — smaller per-seal but requires a chain of deltas for recovery.
If any delta in the chain is corrupt, recovery from that point is impossible.
Full sparse snapshots at configurable frequency are simpler and independently
restorable. LZ4 compression makes size acceptable.

**gzip instead of LZ4**
Rejected — gzip at 100MB/s write speed would add seconds to snapshot write time
at large account counts. LZ4 at 700MB/s write speed keeps snapshot writes under
250ms. Compression ratio difference is acceptable given sparse data is already
small.

**Separate snapshot trigger channel**
Rejected — the existing WAL → Snapshot queue already carries all WAL entries to
the Snapshotter. Adding `SegmentSealed` as a WalEntry variant keeps communication
in-band and consistent with the existing pipeline model. No new channels, no new
shared atomics.

---

## References

- ADR-001 — entries-based execution model, TxMetadata structure, WAL record format
- ADR-002 — Vec-based balance storage, Vec<AtomicI64> balance cache
- ADR-003 — Ledger API, LedgerConfig
- ADR-005 — PressureManager, park/unpark, SnapshotStorer idle behaviour
- `src/wal.rs` — existing WAL implementation
- `src/snapshot.rs` — existing Snapshot and SnapshotStorer
- `src/entities.rs` — TxMetadata, TxEntry, WalEntry
- PostgreSQL WAL — CRC32C per record, segmented files, checkpoint mechanism
- TigerBeetle — CRC32C, explicit corruption rejection
- RocksDB — LZ4 default compression, segmented SST files
- `crc32c` crate — hardware-accelerated CRC32C
- `lz4_flex` crate — pure Rust LZ4 compression