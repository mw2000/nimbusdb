//! Thread-safe Bitcask storage for Unix. Share a `Db` with `Arc` and drop it to close.
//! A commit writes one frame. Call `Db::sync` for a durability barrier unless
//! `Options::sync_on_commit` is enabled. Never modify files behind an open database.

mod batch;
pub use batch::{Batch, Pending};

mod db;
pub use db::{DEFAULT_TTL, Db, Options, Rows};

mod event;
pub use event::Event;

mod observe;
pub use observe::{Meter, Observe};
