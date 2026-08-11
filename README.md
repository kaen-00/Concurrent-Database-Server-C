# Concurrent B-Tree Database Server

A lightweight, concurrent, ACID-compliant database server written in C for Linux. Built from scratch using POSIX APIs — no external libraries beyond the C standard library and pthreads.

---

## Features

### Storage Engine
- **Fixed 4 KB pages** — all data lives on disk in uniform 4096-byte blocks, making I/O predictable and cache-friendly
- **B-Tree index** — keys are 64-bit unsigned integers; values are fixed 128-byte payloads; tree auto-splits and grows as data is inserted
- **Clock-eviction buffer pool** — a configurable in-memory page cache with second-chance eviction; dirty pages are written back on eviction or shutdown
- **Persistent root tracking** — the active B-Tree root page ID is written into the header page (Page 0) on every root change, so the tree survives restarts correctly
- **Native unbuffered I/O** — uses `pread`/`pwrite` directly; no `fseek` + lock gymnastics, making reads and writes safe under concurrent access

### Transactions & ACID Guarantees
- **Atomicity** — every write is first appended to the Write-Ahead Log; if the process crashes mid-transaction, boot recovery discards the partial work
- **Consistency** — the B-Tree invariant (sorted keys, correct child pointers, valid split promotion) is always maintained before a page is marked dirty
- **Isolation** — Strict Two-Phase Locking (SS2PL): shared locks for reads, exclusive locks for writes; all locks are held until the transaction explicitly commits or aborts, preventing dirty reads and non-repeatable reads
- **Durability** — on `COMMIT`, the WAL record is flushed to disk via `fdatasync` before the function returns; power loss after a commit cannot lose the data

### Crash Recovery
- **Redo pass** — on startup, all operations belonging to committed transactions are replayed into the B-Tree
- **Undo pass** — any operations from transactions that never committed (i.e., were active when the process died) are reversed in reverse log order
- The database is always left in a consistent state after recovery regardless of where the crash occurred

### Concurrency
- **Thread pool** — 8 worker threads share a POSIX condition-variable-based FIFO job queue; each accepted TCP connection is dispatched to a free worker
- **Deadlock prevention** — `tx_lock` uses `pthread_cond_timedwait` with a 1-second timeout; a transaction that cannot acquire a lock within 1 s is automatically aborted and its changes rolled back
- **Lock manager** — a global linked-list lock table protected by a single `pthread_mutex_t`; lock upgrades (shared → exclusive) are supported within the same transaction

### Network Protocol
- Plain ASCII, line-delimited commands over TCP — no binary framing, no serialization library needed
- Supports both **explicit transactions** (multi-command `BEGIN` / `COMMIT` / `ABORT` blocks) and **auto-commit** (single commands without `BEGIN` auto-wrap a transaction)

---

## File & Folder Structure

```
Concurrent Database Server Linux/
│
├── db.h          # All type definitions, constants, and inline node accessors
│                 # Contains: HeaderPage, Frame, PageMgr, BTree structs
│                 # Contains: inline leaf/internal node read-write helpers
│                 # Declares:  pm_open/close/alloc/fetch/unpin/flush_all
│                 # Declares:  bt_open/close/get/put/del
│
├── db.c          # Implementation of the storage layer (3 sections)
│                 # Section 1 — disk_read / disk_write (pread/pwrite loops)
│                 # Section 2 — Buffer pool (clock eviction, pin/unpin)
│                 # Section 3 — B-Tree node helpers (leaf/internal insert, delete)
│                 # Section 4 — B-Tree operations (bt_get, bt_put, bt_del,
│                 #              split_leaf, split_inode, insert_into_parent)
│
├── tx.h          # WAL record format (WalRec), operation type constants
│                 # Declares: tx_init, tx_shutdown, tx_recover
│                 # Declares: tx_begin, tx_commit, tx_abort
│                 # Declares: tx_log_write, tx_lock
│
├── tx.c          # Implementation of the transaction layer (4 sections)
│                 # Section 1 — WAL state (append-only file, LSN counter)
│                 # Section 2 — Lock manager state (LockEntry list, TxState list,
│                 #              TxLock per-tx held locks, Undo per-tx undo chain)
│                 # Section 3 — tx_lock (Strict 2PL with timed deadlock guard)
│                 # Section 4 — tx_begin / tx_commit / tx_abort / tx_recover
│
├── server.c      # TCP server, thread pool, protocol parser, main()
│                 # Contains: job queue (pthread mutex + condvar FIFO)
│                 # Contains: worker() — reads lines, dispatches commands
│                 # Contains: run_tests() — offline self-test suite
│                 # Contains: main() — --server <port> or test mode
│
└── Makefile      # Builds db.c + tx.c + server.c → db_server (-lpthread)
```

### Runtime files (created on first run)

| File | Description |
|---|---|
| `database.db` | Binary database file; Page 0 = header, Page 1+ = B-Tree nodes |
| `database.wal` | Append-only Write-Ahead Log; fixed-size `WalRec` records |

---

## Building

### Requirements
- GCC (any version supporting C11)
- GNU Make
- Linux (any distribution)

### Compile
```bash
make
```

Produces the `db_server` executable. Object files are placed alongside source files.

### Clean
```bash
make clean
```

Removes object files, the binary, and any leftover `.db` / `.wal` files.

---

## Running

### Mode 1 — Offline test suite
Running without arguments executes a built-in self-test that verifies the B-Tree engine, transaction commit/abort, and crash recovery — no network involved:
```bash
./db_server
```

Expected output:
```
[TEST] opening db...
[TEST] B-Tree OK
[TEST] Commit/Abort OK
[TEST] Crash Recovery OK
[TEST] ALL TESTS PASSED
```

### Mode 2 — TCP server
```bash
./db_server --server <port>
```

Example:
```bash
./db_server --server 8080
```

The server will:
1. Open (or create) `database.db` and `database.wal`
2. Run the WAL recovery pass to restore a consistent state
3. Start 8 worker threads
4. Begin accepting TCP connections on the specified port

---

## Protocol Reference

Connect with any TCP client (e.g. `nc`, `telnet`, or a custom client):
```bash
nc localhost 8080
```

Commands are **newline-terminated** ASCII strings. The server replies to each command immediately.

### Commands

| Command | Description | Response |
|---|---|---|
| `BEGIN` | Start a new explicit transaction | `TXID <id>` |
| `GET <key>` | Read a value by integer key | `VALUE <payload>` or `NOT_FOUND` |
| `SET <key> <value>` | Write or overwrite a value | `OK` |
| `DELETE <key>` | Remove a key | `OK` or `NOT_FOUND` |
| `COMMIT` | Persist all writes and release locks | `OK` |
| `ABORT` | Roll back all writes and release locks | `OK` |

- `<key>` must be a non-negative 64-bit integer
- `<value>` is any string up to 127 bytes (stored as a fixed 128-byte padded slot)
- Commands outside a `BEGIN` block are **auto-committed** (each wraps its own transaction)

### Example sessions

#### Auto-commit (no BEGIN needed)
```
SET 1 alice
OK
GET 1
VALUE alice
DELETE 1
OK
GET 1
NOT_FOUND
```

#### Explicit multi-command transaction
```
BEGIN
TXID 3
SET 10 foo
OK
SET 20 bar
OK
GET 10
VALUE foo
COMMIT
OK
```

#### Rolling back a transaction
```
BEGIN
TXID 4
SET 99 bad_data
OK
ABORT
OK
GET 99
NOT_FOUND
```

#### Deadlock prevention (lock timeout)
If a second client holds a lock and the first client's `tx_lock` times out after 1 second:
```
GET 42
ABORTED
```

The client should handle `ABORTED` by retrying the transaction.

---

## How It Works — Data Flow

```
Client sends: "SET 42 hello\n"
       │
       ▼
  worker thread reads line, parses command
       │
       ├─► tx_begin()          — generate transaction ID, log OP_BEGIN to WAL
       ├─► tx_lock(root, EXCL) — acquire exclusive lock on root page (1s timeout)
       ├─► bt_get(42, old)     — check if key exists (for UPDATE vs INSERT log type)
       ├─► tx_log_write(...)   — append WalRec to WAL + push Undo action to tx state
       ├─► bt_put(42, "hello") — walk tree, insert into leaf, split if full
       └─► tx_commit()         — append OP_COMMIT, fdatasync WAL, flush dirty pages,
                                  release locks, wake waiting threads
       │
       ▼
  send "OK\n" to client
```

---

## Design Decisions & Constraints

| Decision | Rationale |
|---|---|
| Fixed 4 KB pages | Matches OS page size; simplifies I/O and avoids partial-write issues |
| Fixed 128-byte values | Eliminates variable-length storage complexity; values can be short strings or serialized structs |
| Table-level locking (root page ID as resource) | Sufficient for correctness within the 4-day scope; avoids row-lock complexity |
| Append-only WAL with fixed-size records | Enables `O(1)` LSN-to-offset mapping and simple backwards scan for undo |
| 1-second lock timeout | Pragmatic deadlock prevention without a full wait-for-graph implementation |
| 8 worker threads | Balances I/O-bound workloads on typical multi-core systems |
