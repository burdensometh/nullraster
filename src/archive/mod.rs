mod audit;
mod core;
mod index;
mod repair;
mod seek;
mod stream;
mod writer;

pub use audit::{audit_seek, audit_stream, AuditScope, AuditSummary, GroupOutcome, GroupReceipt};
pub use index::{Entry, Index};
pub use repair::reindex;
pub use seek::{IndexMode, SeekReader};
pub use stream::StreamReader;
pub use writer::ArchiveWriter;

/// Batch fan-out queries are implemented in [`crate::batch`]; this re-export
/// keeps the archive module a convenient entry point for batch readers.
pub use crate::batch;

pub(crate) use core::ReaderCore;
pub(crate) use seek::{footer_at, frame_at, header_at, load_index, read_at, rebuild};

use crate::rows::{Origin, Query};
use crate::meter::Limits;
use crate::wire::FrameHeader;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Damage {
    #[default]
    Stop,
    Report,
}

#[derive(Clone, Debug, Default)]
pub struct Options {
    pub limits: Limits,
    pub query: Query,
    pub damage: Damage,
}

pub(crate) fn frame_origin(header: FrameHeader) -> Origin {
    Origin {
        offset: header.offset,
        end: header.end,
        checksum: header.checksum,
    }
}
