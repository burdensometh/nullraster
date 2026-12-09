use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;

use crate::meter::{Allocation, Counter, Coverage, Evidence};
use crate::rows::{Event, GroupStamp, Schema, GROUP_PREFIX};
use crate::wire::{
    read_exact_at, Code, Fault, Frame, FrameHeader, FrameKind, Result, Trailer, FRAME_HEADER,
    MAGIC, TRAILER_LEN,
};

use super::core::ReaderCore;
use super::{Entry, Index, Options};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IndexMode {
    Required,
    #[default]
    Recover,
    Rebuild,
}

pub struct SeekReader<R> {
    input: R,
    core: ReaderCore,
    index: Index,
    remaining: Range<usize>,
    failed: bool,
}

impl<R: Read + Seek> SeekReader<R> {
    pub fn open(mut input: R, options: Options, mode: IndexMode) -> Result<Self> {
        let end = input
            .seek(SeekFrom::End(0))
            .map_err(|error| Fault::io(error, 0))?;
        let mut core = ReaderCore::new(options, Coverage::Index);
        let mut magic = [0; MAGIC.len()];
        read_at(&mut input, &mut core, 0, &mut magic)?;
        if let Some(bad) = magic
            .iter()
            .zip(MAGIC)
            .position(|(actual, expected)| *actual != expected)
        {
            return Err(Fault::new(
                Code::Magic,
                bad as u64,
                "archive magic mismatch",
            ));
        }
        let begin = MAGIC.len() as u64;
        let header = header_at(&mut input, &mut core, begin, end)?;
        let schema_frame = frame_at(&mut input, &mut core, header)?;
        core.schema(&schema_frame)?;
        let first_group = header.end;
        drop(schema_frame);

        let index = match mode {
            IndexMode::Rebuild => {
                core.evidence.coverage = Coverage::Rebuilt;
                rebuild(&mut input, &mut core, first_group, end)?
            }
            IndexMode::Required | IndexMode::Recover => {
                let footer = footer_at(&mut input, &mut core, first_group, end);
                let indexed = footer
                    .and_then(|footer| load_index(&mut input, &mut core, footer, first_group, end));
                match indexed {
                    Ok(index) => index,
                    Err(fault)
                        if mode == IndexMode::Recover
                            && !matches!(fault.code, Code::Io | Code::Limit) =>
                    {
                        core.evidence.coverage = Coverage::Rebuilt;
                        core.evidence.index_fault = Some(fault);
                        rebuild(&mut input, &mut core, first_group, end)?
                    }
                    Err(fault) => return Err(fault),
                }
            }
        };
        let remaining = index.between(core.options.query.range);
        core.evidence.metrics.add(
            Counter::GroupsSkipped,
            (index.entries().len() - remaining.len()) as u64,
        );
        Ok(Self {
            input,
            core,
            index,
            remaining,
            failed: false,
        })
    }

    pub fn schema(&self) -> &Schema {
        self.core.schema.as_ref().expect("open validated schema")
    }

    pub fn index(&self) -> &Index {
        &self.index
    }

    pub fn evidence(&self) -> &Evidence {
        &self.core.evidence
    }

    pub fn next_event(&mut self) -> Result<Option<Event>> {
        if self.failed {
            return Err(Fault::new(
                Code::State,
                0,
                "seek reader encountered a terminal error",
            ));
        }
        let result = self.read_next();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn read_next(&mut self) -> Result<Option<Event>> {
        let Some(position) = self.remaining.next() else {
            return Ok(None);
        };
        let entry = self.index.entries()[position];
        let header = header_at(
            &mut self.input,
            &mut self.core,
            entry.origin.offset,
            entry.origin.end,
        )?;
        if header.kind != FrameKind::Group || super::frame_origin(header) != entry.origin {
            return Err(Fault::new(
                Code::Index,
                entry.origin.offset,
                "indexed group headers changed",
            ));
        }
        let frame = frame_at(&mut self.input, &mut self.core, header)?;
        let stamp = GroupStamp::decode(&frame.payload, header.payload_offset)?;
        if stamp.span != entry.rows {
            return Err(Fault::new(
                Code::Index,
                header.payload_offset,
                "indexed row interval changed",
            ));
        }
        self.core.group(&frame, stamp)
    }

    pub fn into_inner(self) -> R {
        self.input
    }
}

fn read_at(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    offset: u64,
    bytes: &mut [u8],
) -> Result<()> {
    input
        .seek(SeekFrom::Start(offset))
        .map_err(|error| Fault::io(error, offset))?;
    let result = read_exact_at(input, bytes, offset);
    let count = match &result {
        Ok(()) => bytes.len(),
        Err(fault) => usize::try_from(fault.offset.saturating_sub(offset)).unwrap_or(0),
    };
    core.physical(count);
    result
}

fn header_at(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    offset: u64,
    boundary: u64,
) -> Result<FrameHeader> {
    if boundary.saturating_sub(offset) < FRAME_HEADER as u64 {
        return Err(Fault::new(
            Code::Truncated,
            boundary,
            "incomplete frame header",
        ));
    }
    let mut bytes = [0; FRAME_HEADER];
    read_at(input, core, offset, &mut bytes)?;
    let header = FrameHeader::parse(&bytes, offset)?;
    if header.end > boundary {
        return Err(Fault::new(
            Code::Truncated,
            boundary,
            "frame crosses end of available bytes",
        ));
    }
    Ok(header)
}

fn frame_at(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    header: FrameHeader,
) -> Result<Frame> {
    if header.length > core.options.limits.working_bytes {
        return Err(Fault::new(
            Code::Limit,
            header.offset + 4,
            "frame buffer exceeds working memory limit",
        ));
    }
    let mut payload = Vec::new();
    core.options.limits.reserve(
        Allocation::Frame,
        &mut payload,
        header.length,
        header.offset + 4,
    )?;
    payload.resize(header.length, 0);
    read_at(input, core, header.payload_offset, &mut payload)?;
    core.payload(payload.len());
    Ok(Frame { header, payload })
}

fn stamp_at(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    header: FrameHeader,
) -> Result<GroupStamp> {
    if header.length < GROUP_PREFIX {
        return Err(Fault::new(
            Code::Truncated,
            header.end,
            "group prefix is truncated",
        ));
    }
    let mut prefix = [0; GROUP_PREFIX];
    read_at(input, core, header.payload_offset, &mut prefix)?;
    GroupStamp::decode(&prefix, header.payload_offset)
}

fn footer_at(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    first: u64,
    end: u64,
) -> Result<Trailer> {
    if end.saturating_sub(first) < TRAILER_LEN as u64 {
        return Err(Fault::new(
            Code::Index,
            end,
            "archive does not include a footer",
        ));
    }
    let offset = end - TRAILER_LEN as u64;
    let mut trailer_bytes = [0; TRAILER_LEN];
    read_at(input, core, offset, &mut trailer_bytes)?;
    let trailer = Trailer::decode(&trailer_bytes, offset)?;
    if trailer.index_offset < first || trailer.index_span < FRAME_HEADER as u32 {
        return Err(Fault::new(
            Code::Index,
            offset + 4,
            "footer location is outside the group region",
        ));
    }
    Ok(trailer)
}

fn load_index(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    footer: Trailer,
    first: u64,
    end: u64,
) -> Result<Index> {
    let tail = end - TRAILER_LEN as u64;
    let header = header_at(input, core, footer.index_offset, tail)?;
    if header.end != tail || header.kind != FrameKind::Index {
        return Err(Fault::new(
            Code::Index,
            header.offset,
            "footer location does not bind to index",
        ));
    }
    let frame = frame_at(input, core, header)?;
    core.charge_checksum(&frame)?;
    let index = Index::decode(&frame, first, &core.options.limits)?;
    for &entry in index.entries() {
        let header = header_at(input, core, entry.origin.offset, footer.index_offset)?;
        if header.kind != FrameKind::Group || super::frame_origin(header) != entry.origin {
            return Err(Fault::new(
                Code::Index,
                header.offset,
                "entry does not match a physical group header",
            ));
        }
        let stamp = stamp_at(input, core, header)?;
        if stamp.span != entry.rows {
            return Err(Fault::new(
                Code::Index,
                header.payload_offset,
                "indexed row interval is wrong",
            ));
        }
    }
    Ok(index)
}

fn rebuild(
    input: &mut (impl Read + Seek),
    core: &mut ReaderCore,
    first: u64,
    end: u64,
) -> Result<Index> {
    let mut index = Index::new(first);
    let mut offset = first;
    while offset < end {
        let header = header_at(input, core, offset, end)?;
        match header.kind {
            FrameKind::Group => {
                let stamp = stamp_at(input, core, header)?;
                index.push(
                    Entry::new(header, stamp),
                    &core.options.limits,
                    header.payload_offset,
                )?;
                offset = header.end;
            }
            FrameKind::Index => break,
            FrameKind::Provenance => {
                // Merge lineage metadata sits between groups and index;
                // it is not part of the group index rebuilt here.
                offset = header.end;
            }
            FrameKind::Schema => {
                return Err(Fault::new(
                    Code::Schema,
                    offset,
                    "unexpected schema during index rebuild",
                ))
            }
        }
    }
    Ok(index)
}
