//! Only a log that was never sealed can have a torn tail. A sealed checkpoint supersedes
//! every log up to its own number, including files left by interrupted cleanup.

mod frame;
pub use frame::{Body, CORRUPT, Change, DELETE, Frame, RECORD, Records};

mod hint;
pub use hint::Hint;

mod index;
pub use index::{INLINE, Index, Location, Storage};

mod log;
pub use log::{Log, SEAL_SECONDS};

mod merge;
pub use merge::Merge;

mod sealer;
pub use sealer::{Pending, Sealer};

mod segment;
pub use segment::{Directory, Entry, Segment, SegmentId, Table};
