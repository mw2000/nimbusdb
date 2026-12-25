//! Only the last log can have a torn tail. A sealed checkpoint supersedes
//! every smaller file number, including files left by interrupted cleanup.

mod frame;
pub use frame::{CORRUPT, Change, Frame};

mod index;
pub use index::{Index, Location, Storage};

mod log;
pub use log::Log;

mod segment;
pub use segment::Segment;
