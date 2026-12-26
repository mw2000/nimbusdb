//! One adapter per store. `durable` means a write returns only once it would
//! survive power loss; otherwise writes may stop at the OS page cache.

use std::path::Path;

use heed::types::Bytes;
use heed::{EnvFlags, EnvOpenOptions, WithoutTls};
use redb::{Durability, ReadableDatabase, ReadableTable, TableDefinition};

/// Any engine's failure.
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// What the workloads need from a store.
pub trait Engine: Send + Sync {
    /// Write one key in its own transaction.
    /// # Errors
    /// Returns the engine's failure.
    fn set(&self, key: &[u8], value: &[u8]) -> Result<()>;

    /// Copy a value into `out`, returning false on a miss.
    /// # Errors
    /// Returns the engine's failure.
    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool>;

    /// Reclaim the space of old values, if the engine has a call for it.
    /// # Errors
    /// Returns the engine's failure.
    fn compact(&self) -> Result<()> {
        Ok(())
    }

    /// Rewrite only files that are at least `percent` dead. Returns false if
    /// the engine has no call for it.
    /// # Errors
    /// Returns the engine's failure.
    fn compact_above(&self, percent: u8) -> Result<bool> {
        let _ = percent;
        Ok(false)
    }

    /// Make every earlier write durable.
    /// # Errors
    /// Returns the engine's failure.
    fn sync(&self) -> Result<()>;
}

/// The engines under test.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// This checkout.
    Nimbus,
    /// The pinned revision this work started from.
    Before,
    /// `RocksDB`, without compression.
    Rocks,
    /// LMDB through heed.
    Lmdb,
    /// redb.
    Redb,
}

impl Kind {
    /// Every engine, in report order.
    pub const ALL: [Self; 5] = [Self::Nimbus, Self::Before, Self::Rocks, Self::Lmdb, Self::Redb];

    /// The name used on the command line and in reports.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Nimbus => "nimbusdb",
            Self::Before => "before",
            Self::Rocks => "rocksdb",
            Self::Lmdb => "lmdb",
            Self::Redb => "redb",
        }
    }

    /// Whether the engine can reclaim space while open.
    #[must_use]
    pub fn compacts(self) -> bool {
        !matches!(self, Self::Lmdb | Self::Redb)
    }

    /// Whether space comes back only when the caller compacts.
    #[must_use]
    pub fn manual(self) -> bool {
        matches!(self, Self::Nimbus | Self::Before)
    }

    /// Open a store in `dir` with 64 MiB files.
    /// # Errors
    /// Returns the engine's failure.
    pub fn open(self, dir: &Path, durable: bool) -> Result<Box<dyn Engine>> {
        self.open_sized(dir, durable, 64 << 20)
    }

    /// Open a store in `dir` whose log files, or `RocksDB` memtables and
    /// tables, hold `segment` bytes. LMDB and redb have no such size.
    /// # Errors
    /// Returns the engine's failure.
    pub fn open_sized(self, dir: &Path, durable: bool, segment: u64) -> Result<Box<dyn Engine>> {
        Ok(match self {
            Self::Nimbus => Box::new(Nimbus(
                nimbusdb::Options {
                    sync_on_commit: durable,
                    segment_bytes: segment,
                    ..Default::default()
                }
                .open(dir)?,
            )),
            Self::Before => Box::new(Before(
                nimbusdb_before::Options {
                    sync_on_commit: durable,
                    segment_bytes: segment,
                    ..Default::default()
                }
                .open(dir)?,
            )),
            Self::Rocks => Box::new(Rocks::open(dir, durable, segment)?),
            Self::Lmdb => Box::new(Lmdb::open(dir, durable)?),
            Self::Redb => Box::new(Redb::open(dir, durable)?),
        })
    }
}

/// This checkout.
pub struct Nimbus(nimbusdb::Db);

impl Engine for Nimbus {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        Ok(self.0.set(key, value)?)
    }

    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool> {
        Ok(self.0.get_into(key, out)?)
    }

    fn compact(&self) -> Result<()> {
        Ok(self.0.compact()?)
    }

    fn compact_above(&self, percent: u8) -> Result<bool> {
        self.0.compact_above(percent)?;
        Ok(true)
    }

    fn sync(&self) -> Result<()> {
        Ok(self.0.sync()?)
    }
}

/// The revision this work started from.
pub struct Before(nimbusdb_before::Db);

impl Engine for Before {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        Ok(self.0.set(key, value)?)
    }

    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool> {
        Ok(self.0.get_into(key, out)?)
    }

    fn compact(&self) -> Result<()> {
        Ok(self.0.compact()?)
    }

    fn sync(&self) -> Result<()> {
        Ok(self.0.sync()?)
    }
}

/// `RocksDB` with a write-ahead log, a bloom filter and a 256 MiB block cache.
pub struct Rocks {
    db: rocksdb::DB,
    write: rocksdb::WriteOptions,
}

impl Rocks {
    /// Open a store in `dir` with `segment`-byte memtables and tables and a
    /// first level of four tables. At 64 MiB these are the defaults.
    /// # Errors
    /// Returns the engine's failure.
    pub fn open(dir: &Path, durable: bool, segment: u64) -> Result<Self> {
        let mut table = rocksdb::BlockBasedOptions::default();
        table.set_bloom_filter(10.0, false);
        table.set_block_cache(&rocksdb::Cache::new_lru_cache(256 << 20));
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        options.set_compression_type(rocksdb::DBCompressionType::None);
        options.set_block_based_table_factory(&table);
        options.increase_parallelism(4);
        options.set_write_buffer_size(usize::try_from(segment)?);
        options.set_target_file_size_base(segment);
        options.set_max_bytes_for_level_base(4 * segment);
        let mut write = rocksdb::WriteOptions::default();
        write.set_sync(durable);
        Ok(Self { db: rocksdb::DB::open(&options, dir)?, write })
    }
}

impl Engine for Rocks {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        Ok(self.db.put_opt(key, value, &self.write)?)
    }

    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool> {
        out.clear();
        let value = self.db.get_pinned(key)?;
        if let Some(value) = &value {
            out.extend_from_slice(value);
        }
        Ok(value.is_some())
    }

    fn compact(&self) -> Result<()> {
        self.db.compact_range::<&[u8], &[u8]>(None, None);
        Ok(())
    }

    fn sync(&self) -> Result<()> {
        Ok(self.db.flush_wal(true)?)
    }
}

/// LMDB. It keeps no checksums, and has no online compaction.
pub struct Lmdb {
    env: heed::Env<WithoutTls>,
    db: heed::Database<Bytes, Bytes>,
}

impl Lmdb {
    /// Open a store in `dir`.
    /// # Errors
    /// Returns the engine's failure.
    pub fn open(dir: &Path, durable: bool) -> Result<Self> {
        let mut options = EnvOpenOptions::new().read_txn_without_tls();
        options.map_size(32 << 30);
        // SAFETY: the directory belongs to this process. NO_SYNC only gives up
        // durability on power loss, which the buffered class allows.
        let env = unsafe {
            if !durable {
                options.flags(EnvFlags::NO_SYNC);
            }
            options.open(dir)?
        };
        let mut txn = env.write_txn()?;
        let db = env.create_database(&mut txn, None)?;
        txn.commit()?;
        Ok(Self { env, db })
    }
}

impl Engine for Lmdb {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut txn = self.env.write_txn()?;
        self.db.put(&mut txn, key, value)?;
        Ok(txn.commit()?)
    }

    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool> {
        out.clear();
        let txn = self.env.read_txn()?;
        let value = self.db.get(&txn, key)?;
        if let Some(value) = value {
            out.extend_from_slice(value);
        }
        Ok(value.is_some())
    }

    fn sync(&self) -> Result<()> {
        Ok(self.env.force_sync()?)
    }
}

const TABLE: TableDefinition<'_, &[u8], &[u8]> = TableDefinition::new("bench");

/// redb with a 256 MiB cache. Its buffered commits are weaker than the others:
/// a process crash loses them too, until the next durable commit.
pub struct Redb {
    db: redb::Database,
    durability: Durability,
}

impl Redb {
    /// Open a store in `dir`.
    /// # Errors
    /// Returns the engine's failure.
    pub fn open(dir: &Path, durable: bool) -> Result<Self> {
        let db = redb::Builder::new().set_cache_size(256 << 20).create(dir.join("redb"))?;
        let txn = db.begin_write()?;
        txn.open_table(TABLE)?;
        txn.commit()?;
        let durability = if durable { Durability::Immediate } else { Durability::None };
        Ok(Self { db, durability })
    }
}

impl Engine for Redb {
    fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut txn = self.db.begin_write()?;
        txn.set_durability(self.durability)?;
        txn.open_table(TABLE)?.insert(key, value)?;
        Ok(txn.commit()?)
    }

    fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Result<bool> {
        out.clear();
        let table = self.db.begin_read()?.open_table(TABLE)?;
        let value = table.get(key)?;
        if let Some(value) = &value {
            out.extend_from_slice(value.value());
        }
        Ok(value.is_some())
    }

    fn sync(&self) -> Result<()> {
        let mut txn = self.db.begin_write()?;
        txn.set_durability(Durability::Immediate)?;
        Ok(txn.commit()?)
    }
}
