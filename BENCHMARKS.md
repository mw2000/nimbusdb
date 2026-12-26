# Benchmarks

At one million keys, NimbusDB uses about half the memory per key that it did before this round of work. Four threads mixing reads and writes get 2.4 to 3.2 times the throughput. Sixteen threads writing durably get 4.7 to 5.6 times the throughput, because they share flushes. While a compaction runs, 99% of calls finish within 35 µs, down from 217 to 1,027 µs. Writes from one thread and write amplification hardly changed.

It reads faster than RocksDB, LMDB and redb in every test here. **RocksDB is still faster for grouped durable writes** (5% to 29%), and **LMDB and redb are faster for one durable writer** with small values.

Two things got slightly worse. Compaction with no other traffic takes 5% to 16% longer. With 16-byte values, the slowest 0.1% of calls during a compaction take 806 µs instead of 422 µs.

## Results

Each number is the median of three rounds with one million 16-byte keys. "Before" is commit `049e498`. Reads and writes visit keys at random, or by a Zipf distribution with exponent 0.99 where marked skewed.

#### 16-byte values

| | nimbusdb | before | rocksdb | lmdb | redb |
|---|---:|---:|---:|---:|---:|
| Load, k/s | 516 | 487 | 211 | 238 | 56.8 |
| Load, CPU µs/op | 1.88 | 2.01 | 4.62 | 4.14 | 17.4 |
| Memory, bytes/key | 56.6 | 135 | 65.1 | 0.10 | 110 |
| Read, 1 thread, k/s | 1633 | 1437 | 337 | 1118 | 520 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 0.54 / 0.99 / 11.8 | 0.61 / 1.10 / 5.29 | 2.63 / 6.70 / 34.0 | 0.78 / 1.52 / 22.6 | 1.78 / 2.98 / 23.7 |
| Read, 4 threads, k/s | 6096 | 4689 | 1588 | 2201 | 750 |
| Skewed read, 4 threads, k/s | 7938 | 6039 | 2222 | 2233 | 754 |
| 50% write, 4 threads, k/s | 545 | 227 | 469 | 101 | 40.8 |
| 50% write, 4 threads, CPU µs/op | 6.27 | 7.31 | 8.41 | 11.9 | 27.7 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 2.31 / 67.7 / 104 | 3.82 / 125 / 210 | 6.20 / 40.2 / 91.4 | 4.82 / 708 / 1539 | 29.2 / 969 / 1746 |
| Skewed 50% write, 4 threads, k/s | 577 | 250 | 494 | 102 | 40.3 |
| Durable write, 1 thread, k/s | 2.38 | 2.46 | 2.31 | 4.13 | 4.85 |
| Durable write, 4 threads, k/s | 4.78 | 2.37 | 6.03 | 4.15 | 4.32 |
| Durable write, 16 threads, k/s | 12.6 | 2.38 | 15.5 | 4.05 | 4.14 |
| Durable write, 16 threads, p50 / p99 / p99.9 µs | 1267 / 1752 / 3746 | 407 / 159934 / 1090015 | 1034 / 1544 / 2072 | 233 / 866 / 1154282 | 230 / 666 / 1229775 |
| Reopen, half garbage, ms | 572 | 904 | 2566 | 0.16 | 3.03 |
| Reopen, compacted, ms | 108 | 407 | 8.63 | n/a | n/a |
| Compaction, idle, ms | 326 | 309 | 368 | n/a | n/a |
| Compaction under load, ms | 548 | 546 | 459 | n/a | n/a |
| 20k/s during compaction, p50 / p99 / p99.9 µs | 2.37 / 18.4 / 806 | 9.68 / 217 / 422 | 9.57 / 262 / 574 | n/a | n/a |
| Bytes written per byte asked | 2.91 | 2.91 | 3.67 | 2.14 | 3.73 |

#### 128-byte values

| | nimbusdb | before | rocksdb | lmdb | redb |
|---|---:|---:|---:|---:|---:|
| Load, k/s | 492 | 459 | 217 | 192 | 52.9 |
| Load, CPU µs/op | 2.07 | 2.21 | 5.06 | 5.15 | 18.6 |
| Memory, bytes/key | 74.3 | 148 | 71.1 | 0.11 | 179 |
| Read, 1 thread, k/s | 1131 | 1009 | 174 | 954 | 479 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 0.78 / 1.37 / 17.2 | 0.80 / 1.97 / 18.4 | 5.17 / 20.2 / 45.5 | 0.92 / 1.72 / 24.6 | 1.81 / 7.08 / 24.0 |
| Read, 4 threads, k/s | 4442 | 3710 | 841 | 1955 | 727 |
| Skewed read, 4 threads, k/s | 5821 | 5129 | 876 | 2277 | 1039 |
| 50% write, 4 threads, k/s | 591 | 186 | 390 | 96.3 | 36.8 |
| 50% write, 4 threads, CPU µs/op | 5.32 | 8.91 | 9.92 | 12.2 | 30.8 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 2.56 / 71.7 / 170 | 4.34 / 150 / 263 | 7.78 / 46.1 / 125 | 5.91 / 719 / 1539 | 34.1 / 1047 / 1726 |
| Skewed 50% write, 4 threads, k/s | 632 | 205 | 393 | 99.7 | 39.8 |
| Durable write, 1 thread, k/s | 2.42 | 2.63 | 2.37 | 3.76 | 4.33 |
| Durable write, 4 threads, k/s | 5.11 | 2.51 | 6.61 | 4.13 | 3.89 |
| Durable write, 16 threads, k/s | 13.6 | 2.42 | 14.3 | 4.13 | 3.90 |
| Durable write, 16 threads, p50 / p99 / p99.9 µs | 1203 / 1640 / 1839 | 398 / 173054 / 886274 | 1116 / 1696 / 3134 | 219 / 747 / 1225812 | 232 / 810 / 1241080 |
| Reopen, half garbage, ms | 237 | 612 | 291 | 0.17 | 8.52 |
| Reopen, compacted, ms | 135 | 455 | 8.31 | n/a | n/a |
| Compaction, idle, ms | 677 | 619 | 727 | n/a | n/a |
| Compaction under load, ms | 992 | 963 | 773 | n/a | n/a |
| 20k/s during compaction, p50 / p99 / p99.9 µs | 3.00 / 32.2 / 1208 | 6.38 / 1027 / 2153 | 11.4 / 145 / 2579 | n/a | n/a |
| Bytes written per byte asked | 2.29 | 2.29 | 3.21 | 1.66 | 3.58 |

#### 1024-byte values

| | nimbusdb | before | rocksdb | lmdb | redb |
|---|---:|---:|---:|---:|---:|
| Load, k/s | 342 | 330 | 160 | 111 | 30.6 |
| Load, CPU µs/op | 3.24 | 3.32 | 10.6 | 8.68 | 29.1 |
| Memory, bytes/key | 70.7 | 139 | 105 | 0.11 | 184 |
| Read, 1 thread, k/s | 877 | 885 | 108 | 638 | 132 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 0.98 / 3.93 / 23.6 | 0.94 / 4.20 / 23.7 | 8.36 / 34.9 / 59.3 | 1.41 / 2.58 / 25.5 | 7.54 / 25.0 / 42.7 |
| Read, 4 threads, k/s | 3399 | 3424 | 364 | 1841 | 282 |
| Skewed read, 4 threads, k/s | 4521 | 4437 | 849 | 2083 | 712 |
| 50% write, 4 threads, k/s | 387 | 163 | 224 | 90.3 | 34.2 |
| 50% write, 4 threads, CPU µs/op | 7.23 | 9.98 | 16.7 | 13.0 | 35.2 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 3.14 / 80.7 / 386 | 5.03 / 179 / 349 | 12.7 / 73.6 / 233 | 6.70 / 650 / 1272 | 37.2 / 1000 / 1599 |
| Skewed 50% write, 4 threads, k/s | 429 | 159 | 199 | 96.2 | 37.9 |
| Durable write, 1 thread, k/s | 2.30 | 2.29 | 2.30 | 2.33 | 2.71 |
| Durable write, 4 threads, k/s | 4.50 | 2.45 | 5.66 | 2.61 | 3.34 |
| Durable write, 16 threads, k/s | 11.0 | 2.36 | 13.7 | 2.68 | 2.71 |
| Durable write, 16 threads, p50 / p99 / p99.9 µs | 1476 / 2042 / 2341 | 402 / 181281 / 1000526 | 1176 / 1701 / 2491 | 258 / 890 / 1659422 | 257 / 977 / 1370567 |
| Reopen, half garbage, ms | 245 | 622 | 66.3 | 0.20 | 207 |
| Reopen, compacted, ms | 85.1 | 217 | 10.6 | n/a | n/a |
| Compaction, idle, ms | 2360 | 2031 | 2861 | n/a | n/a |
| Compaction under load, ms | 2854 | 2636 | 4926 | n/a | n/a |
| 20k/s during compaction, p50 / p99 / p99.9 µs | 3.39 / 27.8 / 1400 | 4.81 / 722 / 3651 | 16.5 / 8442 / 16702 | n/a | n/a |
| Bytes written per byte asked | 1.85 | 1.85 | 5.29 | 3.20 | 5.77 |

#### Larger than memory

Eight million 1,024-byte values on a machine with 7 GB of memory, one round only. LMDB and redb were left out because loading them would take too long. Reads and compaction mostly wait for the disk here. No engine kept up with 20,000 calls a second while compacting, so that test is left out.

| | nimbusdb | before | rocksdb |
|---|---:|---:|---:|
| Load, k/s | 318 | 312 | 139 |
| Load, CPU µs/op | 3.44 | 3.48 | 15.5 |
| Memory, bytes/key | 64.9 | 135 | 25.7 |
| Read, 1 thread, k/s | 3.43 | 4.27 | 1.53 |
| Read, 1 thread, p50 / p99 / p99.9 µs | 9.99 / 1480 / 9116 | 9.59 / 1006 / 1419 | 117 / 7862 / 104177 |
| Read, 4 threads, k/s | 15.5 | 13.5 | 5.32 |
| Skewed read, 4 threads, k/s | 41.5 | 39.7 | 5.50 |
| 50% write, 4 threads, k/s | 36.1 | 28.4 | 9.21 |
| 50% write, 4 threads, CPU µs/op | 27.6 | 26.8 | 112 |
| 50% write, 4 threads, p50 / p99 / p99.9 µs | 6.27 / 1026 / 1786 | 17.4 / 2004 / 4796 | 15.7 / 5924 / 101173 |
| Skewed 50% write, 4 threads, k/s | 165 | 78.4 | 15.4 |
| Reopen, half garbage, ms | 2799 | 6426 | 479 |
| Reopen, compacted, ms | 1016 | 2365 | 96.4 |
| Compaction, idle, ms | 88247 | 91772 | 45702 |

### How to read them

- Durable means a write returns once it would survive power loss. The other writes stop at the OS page cache, so they survive a killed process. redb is the exception: its buffered commits do not survive that either.
- LMDB keeps no checksums. The other engines verify them on every read.
- Memory counts private memory after loading, so LMDB's mapped pages do not show. NimbusDB's figure includes up to 16 MB for the hint of the active log, which is why it is higher at 128 and 1,024 bytes. The index alone takes 57 bytes per 16-byte key.
- During compaction, two threads make 20,000 calls a second in total, half of them writes. Latency counts from when each call was due. LMDB and redb cannot compact while open.
- LMDB and redb let one thread hold the write lock repeatedly, so a few durable writers wait up to two seconds. Their p50 looks good because it leaves those waits out.
- "Half garbage" is one million keys loaded, then one million random overwrites, reopened in a new process with a warm page cache.

### How to repeat them

```bash
cd crates/bench
cargo run --release -- [ROUNDS] [KEYS] [VALUE BYTES,...] [ENGINE,...] [GROUP,...]
cargo run --release -- 3 1000000 16,128,1024
cargo run --release -- 1 8000000 1024 nimbusdb,before,rocksdb buffered,recovery
```

It is a workspace of its own, so building NimbusDB never builds RocksDB. The full output also has CPU time, p50, p99, p99.9 and the maximum for every phase.

These ran on a cloud VM with 4 virtual CPUs (2 cores of a 2.6 GHz Xeon), 7 GB of memory, ext4 and Linux 6.1. The disk and the CPU are shared with other machines, so differences under 10% may be noise.

## What changed

**Readers no longer wait for the writer.** One lock used to cover the index, the write and, for durable commits, the flush. Now the index has 64 shards with a lock each, and only the memory update happens under one. A batch locks every shard, so it still appears all at once.

**The index holds each key in one run of bytes.** A key used to cost a 48-byte map slot and an allocation of its own. Now a 4-byte table slot points into an arena where 28 bytes of metadata sit next to the key.

**Concurrent commits are written together.** Callers encode into a shared buffer. One of them writes it, flushes once if the database is durable, and publishes the commits in order. Nobody sees a durable commit before its flush.

**Waiting writers spin briefly before they sleep.** A buffered write takes about 2 µs, less than sleeping and waking. Four writers went from 116,000 to between 335,000 and 419,000 writes a second. Durable writers sleep at once.

**Metric handles are looked up once, when the database opens.** Looking them up on each call took about 30% of a cached read, even with no recorder installed.

**Full 4 MiB steps of the active log are memory-mapped.** Those bytes never change, so this needs no new `unsafe` code. Reads of recent values became 40% to 105% faster.

**Compaction flushes its output every 16 MiB, and locks one shard at a time.** A single flush at the end left so much unwritten data that the kernel stalled foreground writes.

**Recovery uses several threads.** Each reads every hint file but fills only its own shards, so each key still sees its records in log order.

## What did not work

| Idea | Result |
|---|---|
| Lock the index for each record during compaction | Compaction took 1.1 s instead of 0.6 s |
| Lock all shards for each chunk of 512 records during compaction | p99 of other calls was 127 µs instead of 9.5 µs |
| Flush the checkpoint once, at the end | p99 of other calls was 6 to 31 ms instead of 0.6 to 4 ms, with 4 KiB values |
| Wait for more commits before a flush | 4 durable writers fell from 5,400 to 4,400 writes a second |
| Tell the kernel to expect random reads | Cold reads of 1.5 GB fell from 566,000 to 9,000 a second over 4 seconds, and cold compaction of 1 GB took 27 s instead of 2.9 s |
| Copy values while holding the shard lock | No faster, and a page fault would block writers |

Three more ideas were not built:

- **Preallocating log files** would avoid a journal commit on each flush, which is probably why LMDB and redb are faster with one durable writer. But the file size would no longer mark the end of the data, so a torn write would look like corruption.
- **Buffering writes in the process** would avoid a system call for each write. A crash of the process would then lose acknowledged writes.
- **Sharing one checksum between the frame and its value** would save about 40 ns of a 3 µs write at 1 KiB.

## What limits it now

- **Writes** spend most of their time in the kernel's `write` call.
- **Reads** spend it on cache misses: the table, the arena, then the value.
- **Durable writes** alternate between two groups of callers, because one group stages its next commits while the other flushes.
- **Compaction** rewrites every live value each time, as in the Bitcask paper. Merging only the files with the most garbage would write less for skewed workloads. It needs a new kind of file and must keep some tombstones, so it is a separate decision.
