//! Compaction output observer API.
//!
//! An observer sees each row that compaction writes to an output SST. Use it to build a
//! side copy of the data, such as one Parquet file per SST.
//!
//! The compactor creates one observer for each output SST. It calls
//! [`CompactionOutputObserver::observe`] for each row in key order. After the SST upload
//! completes, it calls [`CompactionOutputObserver::finish`]. If the compactor abandons the
//! SST, it drops the observer without a call to `finish`.
//!
//! Observers are best effort. An observer error does not fail the compaction. The compactor
//! logs the error, drops the observer, and continues. Thus a reader must not expect a side
//! copy for each SST. It must make the missing copies from the SST itself.
//!
//! The compactor calls `finish` before it commits the manifest. If the compaction fails
//! later, the side copy belongs to an SST that never enters the manifest. The owner of the
//! side copies must delete such orphans.
//!
//! Memtable flushes do not call observers. Only compaction does. Thus observers run on the
//! compaction worker, which can run in a different process from the writer.

use crate::types::RowEntry;
use async_trait::async_trait;
use thiserror::Error;
use ulid::Ulid;

/// Information about one compaction output SST.
#[derive(Debug, Clone)]
pub struct CompactionOutputContext {
    /// The ID of the output SST. A reader finds the same ID in the manifest.
    pub sst_id: Ulid,
    /// The destination sorted run ID for the compaction.
    pub destination: u32,
    /// True if the destination sorted run is the last (oldest) run after compaction.
    pub is_dest_last_run: bool,
}

/// Errors from a compaction output observer.
#[derive(Debug, Error)]
#[error("compaction output observer error: {0}")]
pub struct CompactionOutputObserverError(#[source] pub Box<dyn std::error::Error + Send + Sync>);

/// Observer for the rows of one compaction output SST.
#[async_trait]
pub trait CompactionOutputObserver: Send {
    /// Observes one row. The compactor calls this for each row of the SST, in the order of
    /// the SST. Return `Err` to stop observing this SST.
    ///
    /// This call is synchronous, because it runs in the compaction merge loop. Keep it fast.
    /// Do I/O in `finish`.
    fn observe(&mut self, entry: &RowEntry) -> Result<(), CompactionOutputObserverError>;

    /// Called after the SST upload completes. Use it to write the side copy.
    async fn finish(self: Box<Self>) -> Result<(), CompactionOutputObserverError>;
}

/// Factory that creates a [`CompactionOutputObserver`] for each compaction output SST.
#[async_trait]
pub trait CompactionOutputObserverSupplier: Send + Sync {
    /// Creates an observer for one output SST. Return `Ok(None)` to skip this SST. An `Err`
    /// skips the SST too, and the compactor logs the error.
    async fn create_observer(
        &self,
        context: &CompactionOutputContext,
    ) -> Result<Option<Box<dyn CompactionOutputObserver>>, CompactionOutputObserverError>;
}
