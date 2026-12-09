mod audit;
mod core;
mod index;
mod merge;
mod provenance;
mod repair;
mod seek;
mod stream;
mod writer;

pub use audit::{audit_seek, audit_stream, AuditScope, AuditSummary, GroupOutcome, GroupReceipt};
pub use index::{Entry, Index};
pub use merge::{
    merge_files, merge_shards, MergeError, MergeIssue, MergeOptions, MergeReport, MergeSource,
    RangeRef, SourceRef,
};
pub use provenance::{
    read_provenance, write_provenance_table, ProvenanceCatalog, ProvenanceRecord, SourceInfo,
    PROVENANCE_VERSION,
};
pub use repair::reindex;
pub use seek::{IndexMode, SeekReader};
pub use stream::StreamReader;
pub use writer::ArchiveWriter;

use crate::meter::Limits;
use crate::rows::{Origin, Query};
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

fn frame_origin(header: FrameHeader) -> Origin {
    Origin {
        offset: header.offset,
        end: header.end,
        checksum: header.checksum,
    }
}
