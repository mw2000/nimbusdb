# Benchmarks

At one million keys, NimbusDB uses about half the memory per key that it did before this work. Four threads mixing reads and writes get 2.2 to 4.5 times the throughput. Sixteen threads writing durably get 4.9 to 5.5 times the throughput, because they share flushes. While a compaction runs, 99% of calls finish within 111 µs, down from 153 to 1,016 µs. Writes from one thread hardly changed.

**Compacting often costs less with `compact_above(50)`**, which rewrites only files that are at least half dead. It writes 17% to 43% fewer bytes than `compact()` for the same disk use.

It reads faster than RocksDB, LMDB and redb in every test here. **RocksDB is still faster for grouped durable writes** (11% to 31%), and **LMDB and redb are faster for one durable writer** with small values.

Two things got worse. `compact()` with no other traffic takes 12% to 37% longer than before. With 1,024-byte values, the slowest 0.1% of calls during a compaction take 6.2 ms instead of 4.9 ms.

## Results

Each number is the median of three rounds with one million 16-byte keys. "Before" is commit `049e498`. Reads and writes visit keys at random, or by a Zipf distribution with exponent 0.99 where marked skewed.

#### 16-byte values

| | nimbusdb | before | rocksdb | lmdb | redb |
|---|---:|---:|---:|---:|---:|
| Load, k/s | 534 | 474 | 207 | 214 | 60.6 |
| Load, CPU µs/op | 1.78 | 2.00 | 4.69 | 4.50 | 16.3 |
| Memory, bytes/key | 60.7 | 135 | 65.1 | 0.09 | 110 |
| Read, 1 thread, k/s | 1787 | 1462 | 324 | 1103 | 513 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 0.49 / 0.93 / 4.39 | 0.60 / 1.09 / 5.57 | 2.69 / 8.22 / 34.6 | 0.79 / 1.56 / 22.1 | 1.79 / 2.93 / 23.8 |
| Read, 4 threads, k/s | 7703 | 4742 | 1584 | 1809 | 1220 |
| Skewed read, 4 threads, k/s | 9128 | 6071 | 2103 | 2254 | 1321 |
| 50% write, 4 threads, k/s | 746 | 232 | 456 | 108 | 45.5 |
| 50% write, 4 threads, CPU µs/op | 4.70 | 7.20 | 8.50 | 11.3 | 24.6 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 2.27 / 52.8 / 95.8 | 3.43 / 124 / 206 | 6.23 / 48.0 / 149 | 4.64 / 681 / 1437 | 29.3 / 877 / 1581 |
| Skewed 50% write, 4 threads, k/s | 963 | 259 | 419 | 112 | 48.1 |
| Durable write, 1 thread, k/s | 2.68 | 2.50 | 2.46 | 4.73 | 4.42 |
| Durable write, 4 threads, k/s | 5.26 | 2.47 | 6.69 | 3.84 | 3.90 |
| Durable write, 16 threads, k/s | 12.5 | 2.57 | 16.4 | 3.93 | 4.02 |
| Durable write, 16 threads, p50 / p99 / p99.9 µs | 1275 / 1883 / 2291 | 379 / 200831 / 869480 | 985 / 1443 / 1852 | 243 / 777 / 1031272 | 233 / 730 / 1593307 |
| Reopen, half garbage, ms | 552 | 891 | 2686 | 0.17 | 2.86 |
| Reopen, compacted, ms | 129 | 397 | 9.78 | n/a | n/a |
| Compaction, idle, ms | 341 | 305 | 382 | n/a | n/a |
| Compaction under load, ms | 597 | 535 | 568 | n/a | n/a |
| 20k/s during compaction, p50 / p99 / p99.9 µs | 2.54 / 16.1 / 142 | 5.00 / 153 / 401 | 10.1 / 47.5 / 153 | n/a | n/a |
| Bytes written per byte asked | 2.91 | 2.91 | 3.67 | 2.14 | 3.73 |

#### 128-byte values

| | nimbusdb | before | rocksdb | lmdb | redb |
|---|---:|---:|---:|---:|---:|
| Load, k/s | 474 | 438 | 231 | 177 | 51.7 |
| Load, CPU µs/op | 2.17 | 2.33 | 4.83 | 5.49 | 19.0 |
| Memory, bytes/key | 77.7 | 152 | 70.0 | 0.11 | 179 |
| Read, 1 thread, k/s | 1113 | 1017 | 184 | 896 | 481 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 0.79 / 1.43 / 17.1 | 0.79 / 1.95 / 17.8 | 5.01 / 18.2 / 42.3 | 0.97 / 1.87 / 25.0 | 1.82 / 6.03 / 26.6 |
| Read, 4 threads, k/s | 4361 | 3100 | 810 | 2085 | 1054 |
| Skewed read, 4 threads, k/s | 6372 | 4602 | 819 | 2166 | 1249 |
| 50% write, 4 threads, k/s | 738 | 176 | 355 | 91.1 | 38.5 |
| 50% write, 4 threads, CPU µs/op | 4.62 | 9.44 | 10.9 | 12.8 | 29.4 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 2.54 / 54.8 / 144 | 4.45 / 159 / 265 | 8.27 / 46.9 / 159 | 6.01 / 727 / 1532 | 33.3 / 1049 / 1949 |
| Skewed 50% write, 4 threads, k/s | 792 | 177 | 354 | 98.2 | 40.4 |
| Durable write, 1 thread, k/s | 2.32 | 2.49 | 2.55 | 3.75 | 4.46 |
| Durable write, 4 threads, k/s | 4.93 | 2.49 | 6.02 | 4.02 | 4.00 |
| Durable write, 16 threads, k/s | 13.2 | 2.38 | 14.7 | 3.99 | 3.93 |
| Durable write, 16 threads, p50 / p99 / p99.9 µs | 1238 / 1649 / 2123 | 402 / 188397 / 965194 | 1088 / 1708 / 2111 | 232 / 775 / 1354108 | 226 / 867 / 1338427 |
| Reopen, half garbage, ms | 267 | 702 | 335 | 0.20 | 7.89 |
| Reopen, compacted, ms | 148 | 425 | 9.09 | n/a | n/a |
| Compaction, idle, ms | 898 | 659 | 770 | n/a | n/a |
| Compaction under load, ms | 1272 | 919 | 857 | n/a | n/a |
| 20k/s during compaction, p50 / p99 / p99.9 µs | 3.43 / 47.2 / 459 | 6.10 / 378 / 867 | 12.9 / 84.6 / 1734 | n/a | n/a |
| Bytes written per byte asked | 2.29 | 2.29 | 3.21 | 1.66 | 3.94 |

#### 1024-byte values

| | nimbusdb | before | rocksdb | lmdb | redb |
|---|---:|---:|---:|---:|---:|
| Load, k/s | 347 | 323 | 155 | 88.5 | 30.5 |
| Load, CPU µs/op | 3.25 | 3.49 | 10.8 | 8.63 | 28.9 |
| Memory, bytes/key | 70.4 | 139 | 103 | 0.11 | 184 |
| Read, 1 thread, k/s | 831 | 871 | 109 | 685 | 132 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 1.02 / 4.25 / 24.8 | 0.95 / 4.21 / 24.9 | 8.30 / 32.9 / 59.3 | 1.31 / 2.31 / 24.4 | 7.51 / 24.9 / 44.8 |
| Read, 4 threads, k/s | 3493 | 3191 | 338 | 1889 | 242 |
| Skewed read, 4 threads, k/s | 4980 | 4118 | 862 | 2031 | 548 |
| 50% write, 4 threads, k/s | 325 | 150 | 268 | 85.7 | 36.9 |
| 50% write, 4 threads, CPU µs/op | 7.90 | 10.8 | 14.4 | 13.6 | 32.4 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 3.12 / 93.8 / 417 | 5.77 / 198 / 399 | 11.0 / 74.0 / 206 | 6.92 / 736 / 1614 | 35.5 / 939 / 1839 |
| Skewed 50% write, 4 threads, k/s | 398 | 147 | 200 | 91.4 | 37.1 |
| Durable write, 1 thread, k/s | 2.35 | 2.47 | 2.51 | 2.36 | 2.88 |
| Durable write, 4 threads, k/s | 4.80 | 2.34 | 6.20 | 2.95 | 2.78 |
| Durable write, 16 threads, k/s | 12.6 | 2.49 | 14.7 | 2.84 | 3.01 |
| Durable write, 16 threads, p50 / p99 / p99.9 µs | 1306 / 1761 / 2172 | 392 / 202535 / 1024024 | 1106 / 1658 / 2032 | 243 / 815 / 1308570 | 241 / 883 / 1451425 |
| Reopen, half garbage, ms | 281 | 632 | 459 | 0.21 | 235 |
| Reopen, compacted, ms | 110 | 261 | 11.3 | n/a | n/a |
| Compaction, idle, ms | 2642 | 1932 | 2986 | n/a | n/a |
| Compaction under load, ms | 3242 | 2903 | 5203 | n/a | n/a |
| 20k/s during compaction, p50 / p99 / p99.9 µs | 4.79 / 111 / 6221 | 5.24 / 1016 / 4896 | 17.6 / 8764 / 17312 | n/a | n/a |
| Bytes written per byte asked | 1.85 | 1.85 | 5.23 | 3.14 | 5.84 |

#### Larger than memory

Eight million 1,024-byte values on a machine with 7 GB of memory, one round only. LMDB and redb were left out because loading them would take too long. Reads and compaction mostly wait for the disk here. No engine kept up with 20,000 calls a second while compacting, so that test is left out.

| | nimbusdb | before | rocksdb |
|---|---:|---:|---:|
| Load, k/s | 321 | 312 | 132 |
| Load, CPU µs/op | 3.38 | 3.46 | 15.8 |
| Memory, bytes/key | 70.5 | 135 | 27.8 |
| Read, 1 thread, k/s | 4.54 | 3.60 | 0.36 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 9.98 / 1005 / 1834 | 9.77 / 4846 / 12107 | 376 / 38434 / 98282 |
| Read, 4 threads, k/s | 15.7 | 11.4 | 1.58 |
| Skewed read, 4 threads, k/s | 42.9 | 42.9 | 7.43 |
| 50% write, 4 threads, k/s | 34.9 | 29.2 | 7.41 |
| 50% write, 4 threads, CPU µs/op | 24.9 | 25.8 | 171 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 6.04 / 684 / 1193 | 6.47 / 1790 / 4703 | 24.7 / 5883 / 101044 |
| Skewed 50% write, 4 threads, k/s | 166 | 82.1 | 16.3 |
| Reopen, half garbage, ms | 4541 | 6758 | 524 |
| Reopen, compacted, ms | 1082 | 2605 | 101 |
| Compaction, idle, ms | 51155 | 89472 | 45085 |

#### Compacting often

One million keys are loaded and overwritten four times over as a warm-up, then eight times over while measuring, one round only. Log files hold 1/64 of the live data. `compact_above(50)` runs each time a log fills. `compact()` runs at the interval that uses the same disk space between compactions. RocksDB compacts by itself, and is free to use a different amount of space.

| | nimbusdb, `compact_above(50)` | nimbusdb, `compact()` | rocksdb |
|---|---:|---:|---:|
| 16 bytes, uniform, bytes written per byte asked | 3.00 | 3.61 | 13.5 |
| 16 bytes, uniform, disk use / live data | 2.83 | 2.83 | 3.07 |
| 16 bytes, skewed, bytes written per byte asked | 2.97 | 4.99 | 7.36 |
| 16 bytes, skewed, disk use / live data | 2.19 | 2.19 | 2.57 |
| 128 bytes, uniform, bytes written per byte asked | 2.50 | 3.37 | 9.36 |
| 128 bytes, uniform, disk use / live data | 1.91 | 1.92 | 1.99 |
| 128 bytes, skewed, bytes written per byte asked | 2.48 | 4.32 | 5.02 |
| 128 bytes, skewed, disk use / live data | 1.65 | 1.65 | 1.66 |
| 1024 bytes, uniform, bytes written per byte asked | 2.14 | 3.43 | 5.52 |
| 1024 bytes, uniform, disk use / live data | 1.51 | 1.51 | 4.94 |
| 1024 bytes, skewed, bytes written per byte asked | 2.05 | 3.04 | 3.95 |
| 1024 bytes, skewed, disk use / live data | 1.61 | 1.61 | 1.73 |

### How to read them

- Durable means a write returns once it would survive power loss. The other writes stop at the OS page cache, so they survive a killed process. redb is the exception: its buffered commits do not survive that either.
- LMDB keeps no checksums. The other engines verify them on every read.
- Memory counts private memory after loading, so LMDB's mapped pages do not show. NimbusDB's figure includes up to 16 MB for the hint of the active log, which is why it is higher at 128 and 1,024 bytes. The index alone takes 61 bytes per 16-byte key.
- During compaction, two threads make 20,000 calls a second in total, half of them writes. Latency counts from when each call was due. LMDB and redb cannot compact while open.
- LMDB and redb let one thread hold the write lock repeatedly, so a few durable writers wait up to two seconds. Their p50 looks good because it leaves those waits out.
- "Half garbage" is one million keys loaded, then one million random overwrites, reopened in a new process with a warm page cache.

### How to repeat them

```bash
cd crates/bench
cargo run --release -- [ROUNDS] [KEYS] [VALUE BYTES,...] [ENGINE,...] [GROUP,...]
cargo run --release -- 3 1000000 16,128,1024
cargo run --release -- 1 8000000 1024 nimbusdb,before,rocksdb buffered,recovery
cargo run --release -- 1 1000000 16,128,1024 nimbusdb,rocksdb churn
```

It is a workspace of its own, so building NimbusDB never builds RocksDB. The full output also has CPU time, p50, p99, p99.9 and the maximum for every phase.

These ran on a cloud VM with 4 virtual CPUs (2 cores of a 2.6 GHz Xeon), 7 GB of memory, ext4 and Linux 6.1. The disk and the CPU are shared with other machines, so differences under 10% may be noise.

## What changed

**Readers no longer wait for the writer.** One lock used to cover the index, the write and, for durable commits, the flush. Now the index has 64 shards with a lock each, and only the memory update happens under one. A batch locks every shard, so it still appears all at once.

**The index holds each key in one run of bytes.** A key used to cost a 48-byte map slot and an allocation of its own. Now a 4-byte table slot points into an arena where 32 bytes of metadata sit next to the key.

**Concurrent commits are written together.** Callers encode into a shared buffer. One of them writes it, flushes once if the database is durable, and publishes the commits in order. Nobody sees a durable commit before its flush.

**Waiting writers spin briefly before they sleep.** A buffered write takes about 2 µs, less than sleeping and waking. Four writers went from 116,000 to between 335,000 and 419,000 writes a second. Durable writers sleep at once.

**Metric handles are looked up once, when the database opens.** Looking them up on each call took about 30% of a cached read, even with no recorder installed.

**Full 4 MiB steps of the active log are memory-mapped.** Those bytes never change, so this needs no new `unsafe` code. Reads of recent values became 40% to 105% faster.

**Compaction flushes its output every 16 MiB, and locks one shard at a time.** A single flush at the end left so much unwritten data that the kernel stalled foreground writes.

**Compaction can leave mostly live files alone.** `compact_above(percent)` rewrites only the files with enough dead data, and each new file takes the place of its neighbors in the log. Every shard counts dead records per file as writes replace them, which costs 4 bytes per key. A deleted key keeps a tombstone while an older file may still hold its value.

**`compact()` makes files four times larger than `compact_above` does.** Each new file needs a flush of the active log, which holds up other calls. With 1,024-byte values, 1.2% of calls during a compaction took over 100 µs, against 0.8% with a single output file. A single file would need free space for a second copy of all live data.

**Recovery uses several threads.** Each reads every hint file but fills only its own shards, so each key still sees its records in log order.

## What did not work

| Idea | Result |
|---|---|
| Lock the index for each record during compaction | Compaction took 1.1 s instead of 0.6 s |
| Lock all shards for each chunk of 512 records during compaction | p99 of other calls was 127 µs instead of 9.5 µs |
| Make files of 64 MB in `compact()` too | 692 calls over 100 µs per compaction instead of 510, with 1 KiB values |
| Delete replaced files only at the end of a compaction | No fewer slow calls, and 1 KiB values took 4.2 s instead of 3.2 s |
| Flush the checkpoint once, at the end | p99 of other calls was 6 to 31 ms instead of 0.6 to 4 ms, with 4 KiB values |
| Wait for more commits before a flush | 4 durable writers fell from 5,400 to 4,400 writes a second |
| Tell the kernel to expect random reads | Cold reads of 1.5 GB fell from 566,000 to 9,000 a second over 4 seconds, and cold compaction of 1 GB took 27 s instead of 2.9 s |
| Find dead data by scanning the files | 356 to 366 ms per million 16-byte values, nearly as long as compacting them |
| Copy values while holding the shard lock | No faster, and a page fault would block writers |

Three more ideas were not built:

- **Preallocating log files** would avoid a journal commit on each flush, which is probably why LMDB and redb are faster with one durable writer. But the file size would no longer mark the end of the data, so a torn write would look like corruption.
- **Buffering writes in the process** would avoid a system call for each write. A crash of the process would then lose acknowledged writes.
- **Sharing one checksum between the frame and its value** would save about 40 ns of a 3 µs write at 1 KiB.

## What limits it now

- **Writes** spend most of their time in the kernel's `write` call.
- **Reads** spend it on cache misses: the table, the arena, then the value.
- **Durable writes** alternate between two groups of callers, because one group stages its next commits while the other flushes.
- **Compaction** still copies the live half of a file that is half dead. A higher percentage copies less and uses more disk.
