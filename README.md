# NimbusDB

NimbusDB is an embedded key-value store for Unix, written in Rust and based on [Bitcask](https://riak.com/assets/bitcask-intro.pdf). It keeps your data in a local directory and runs inside your application.

You can write several keys atomically, scan by prefix, and watch for changes. Keys expire after seven days by default. Use `set_with_ttl` to choose a different lifetime.

```rust
use nimbusdb::Db;

fn main() -> std::io::Result<()> {
    let db = Db::open("data")?;
    db.set(b"user:7", b"Ada")?;
    db.sync()?;
    assert_eq!(db.get(b"user:7")?, Some(b"Ada".to_vec()));
    Ok(())
}
```

Writes go to the OS page cache by default. Call `sync()` to flush them to disk, or enable `Options::sync_on_commit` for every write. Threads that write at the same time share one flush.

Call `compact()` to remove every deleted, expired and replaced value from disk. To reclaim space often, call `compact_above(50)` instead: it only rewrites files that are at least half dead, so it writes much less. Reads and writes continue while either runs. Sealed files get small hint files beside them, so a large database opens without reading its values.

Every operation emits a tracing span, and counters and latency histograms are recorded under the `nimbusdb.*` and `nimbusdb_storage.*` metrics. Install your metrics recorder before you open the database. See `crates/core/examples/telemetry.rs` for a Prometheus exporter and optional OTLP setup.

NimbusDB is experimental. Use a dedicated directory. It can't read databases created by the old Go implementation.

You can [report bugs and request features](https://github.com/mw2000/nimbusdb/issues) on GitHub.

#### Building

NimbusDB needs Rust 1.90 or later.

```bash
git clone https://github.com/mw2000/nimbusdb.git
cd nimbusdb
cargo build --release -p nimbusdb
```

#### Testing

Run the workspace tests, deterministic simulator, end-to-end suite, and fuzzer:

```bash
cargo test --workspace
cargo run --release --bin sim -- 271828 10000
cargo run --release --bin e2e
cargo run --release --bin fuzz -- 314159 20000
```

#### Benchmarks

[BENCHMARKS.md](BENCHMARKS.md) compares NimbusDB with RocksDB, LMDB and redb, and explains the design choices behind the numbers. Repeat a quick or a full run with:

```bash
cargo bench -p nimbusdb
cd crates/bench && cargo run --release
```

The second one builds RocksDB, so it needs a C++ compiler and libclang.

#### License

[MIT](LICENSE)
