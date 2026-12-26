//! Only a log that was never sealed can have a torn tail. A sealed checkpoint or part
//! supersedes every segment inside its range, including files left by interrupted cleanup.

mod frame;
pub use frame::{Body, CORRUPT, Change, DELETE, Frame, RECORD, Records};

mod hint;
pub use hint::Hint;

mod index;
pub use index::{Cursor, Dead, Entries, INLINE, Index, Ledger, Location, Part, Shard, Storage};

mod log;
pub use log::{Log, SEAL_SECONDS, Stage, Turn, UNSEALED, Writer};

mod merge;
pub use merge::{Merge, Pick, Walk};

mod sealer;
pub use sealer::{Pending, Sealer};

mod segment;
pub use segment::{Directory, Entry, Handle, Kind, Segment, SegmentId, Table};
