use crate::meter::{Allocation, Limits};
use crate::rows::{GroupStamp, Origin, RowSpan};
use crate::wire::{Code, Cursor, Fault, Frame, FrameHeader, FrameKind, Result, FRAME_HEADER};
use std::ops::Range;

const ENTRY_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub rows: RowSpan,
    pub origin: Origin,
}

impl Entry {
    pub(crate) fn new(header: FrameHeader, stamp: GroupStamp) -> Self {
        Self {
            rows: stamp.span,
            origin: super::frame_origin(header),
        }
    }

    fn decode(input: &mut Cursor<'_>) -> Result<Self> {
        let position = input.offset();
        let start = input.u64()?;
        let end = input.u64()?;
        let offset = input.u64()?;
        let span = u64::from(input.u32()?);
        let checksum = input.u32()?;
        let rows = RowSpan::new(start, end)
            .map_err(|_| Fault::new(Code::Index, position, "invalid indexed row interval"))?;
        if rows.is_empty() {
            return Err(Fault::new(
                Code::Index,
                position,
                "empty indexed row interval",
            ));
        }
        if span < (FRAME_HEADER + crate::rows::GROUP_PREFIX) as u64 {
            return Err(Fault::new(
                Code::Index,
                position + 24,
                "indexed span is too small",
            ));
        }
        let end = offset
            .checked_add(span)
            .ok_or_else(|| Fault::new(Code::Index, position + 16, "indexed byte span overflows"))?;
        Ok(Self {
            rows,
            origin: Origin {
                offset,
                end,
                checksum,
            },
        })
    }

    fn write(self, output: &mut Vec<u8>) -> Result<()> {
        let span = u32::try_from(self.origin.span()).map_err(|_| {
            Fault::new(
                Code::Limit,
                self.origin.offset,
                "indexed byte span exceeds format",
            )
        })?;
        output.extend_from_slice(&self.rows.start().to_le_bytes());
        output.extend_from_slice(&self.rows.end().to_le_bytes());
        output.extend_from_slice(&self.origin.offset.to_le_bytes());
        output.extend_from_slice(&span.to_le_bytes());
        output.extend_from_slice(&self.origin.checksum.to_le_bytes());
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Index {
    entries: Vec<Entry>,
    first_group: u64,
}

impl Index {
    pub(crate) fn new(first_group: u64) -> Self {
        Self {
            entries: Vec::new(),
            first_group,
        }
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn first_group(&self) -> u64 {
        self.first_group
    }

    pub fn between(&self, window: Option<RowSpan>) -> Range<usize> {
        let Some(window) = window else {
            return 0..self.entries.len();
        };
        if window.is_empty() {
            return 0..0;
        }
        let start = self
            .entries
            .partition_point(|entry| entry.rows.end() <= window.start());
        let end = self
            .entries
            .partition_point(|entry| entry.rows.start() < window.end());
        start..end
    }

    pub(crate) fn tail(&self) -> u64 {
        self.entries
            .last()
            .map(|item| item.origin.end)
            .unwrap_or(self.first_group)
    }

    pub(crate) fn check_next(&self, entry: Entry, limits: &Limits, offset: u64) -> Result<()> {
        if entry.origin.offset != self.tail() {
            return Err(Fault::new(
                Code::Index,
                offset,
                "indexed groups are not physically contiguous",
            ));
        }
        if self
            .entries
            .last()
            .is_some_and(|prior| prior.rows.end() > entry.rows.start())
        {
            return Err(Fault::new(
                Code::Interval,
                offset,
                "row groups overlap or are out of order",
            ));
        }
        limits.check(Allocation::Index, self.entries.len() + 1, offset)?;
        Ok(())
    }

    pub(crate) fn push(&mut self, entry: Entry, limits: &Limits, offset: u64) -> Result<()> {
        self.check_next(entry, limits, offset)?;
        if self.entries.len() == self.entries.capacity() {
            let available = limits.groups - self.entries.len();
            let reserve = self.entries.len().max(8).min(available);
            limits.reserve(Allocation::Index, &mut self.entries, reserve, offset)?;
        }
        self.entries.push(entry);
        Ok(())
    }

    pub(crate) fn finish(&self, offset: u64) -> Result<()> {
        // The index must start at or after the end of the last group frame.
        // A merge archive places a kind-4 provenance frame in that gap, so
        // equality is only required for ordinary archives.
        if offset < self.tail() {
            return Err(Fault::new(
                Code::Index,
                offset,
                "last group does not reach index",
            ));
        }
        Ok(())
    }

    pub(crate) fn decode(frame: &Frame, first_group: u64, limits: &Limits) -> Result<Self> {
        if frame.header.kind != FrameKind::Index {
            return Err(Fault::new(
                Code::Index,
                frame.header.offset,
                "footer points outside an index frame",
            ));
        }
        frame.verify()?;
        let mut input = Cursor::new(&frame.payload, frame.header.payload_offset)?;
        let count = input.u32()? as usize;
        limits.check(Allocation::Index, count, frame.header.payload_offset)?;
        if input.remaining() / ENTRY_BYTES != count || input.remaining() % ENTRY_BYTES != 0 {
            return Err(Fault::new(
                Code::Index,
                input.offset(),
                "index count disagrees with frame size",
            ));
        }
        let mut index = Self::new(first_group);
        limits.reserve(Allocation::Index, &mut index.entries, count, input.offset())?;
        for _ in 0..count {
            let offset = input.offset();
            let entry = Entry::decode(&mut input)?;
            index.push(entry, limits, offset)?;
        }
        index.finish(frame.header.offset)?;
        input.end()?;
        Ok(index)
    }

    pub(crate) fn encode(&self, limits: &Limits, offset: u64) -> Result<Vec<u8>> {
        let count = u32::try_from(self.entries.len())
            .map_err(|_| Fault::new(Code::Limit, offset, "index count exceeds format"))?;
        let size = self
            .entries
            .len()
            .checked_mul(ENTRY_BYTES)
            .and_then(|len| len.checked_add(4))
            .ok_or_else(|| {
                Fault::new(
                    Code::Limit,
                    offset,
                    "index payload exceeds addressable length",
                )
            })?;
        let mut payload = Vec::new();
        limits.reserve(Allocation::Frame, &mut payload, size, offset)?;
        payload.extend_from_slice(&count.to_le_bytes());
        for &entry in &self.entries {
            entry.write(&mut payload)?;
        }
        Ok(payload)
    }
}
