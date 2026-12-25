//! Change notifications delivered to a watcher.

/// One committed change. Old/new presence distinguishes create, update and delete.
#[derive(Debug)]
pub struct Event {
    /// Process-local sequence number shared by all changes in one commit.
    pub commit: u64,
    /// Changed key.
    pub key: Vec<u8>,
    /// Value before this commit, if live.
    pub old: Option<Vec<u8>>,
    /// Value after this commit, if live.
    pub new: Option<Vec<u8>>,
}
