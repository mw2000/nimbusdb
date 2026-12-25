//! Only the last log can have a torn tail. A sealed checkpoint supersedes
//! every log up to its own number, including files left by interrupted cleanup.

mod frame;
pub use frame::{CORRUPT, Change, DELETE, Frame, RECORD, Records};

mod hint;
pub use hint::Hint;

mod index;
pub use index::{INLINE, Index, Location, Storage};

mod log;
pub use log::Log;

mod merge;
pub use merge::Merge;

mod segment;
pub use segment::{Directory, Segment, SegmentId, Table};
