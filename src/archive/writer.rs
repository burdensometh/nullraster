use std::collections::BTreeMap;
use std::io::Write;

use super::repair::write_at;
use super::{Entry, Index};
use crate::meter::{Allocation, Limits};
use crate::rows::{
    encode_group, encode_sparse_group, Cell, GroupStamp, RowSpan, Schema, SparseGroup,
};
use crate::runs::Scale;
use crate::wire::{
    checked_end, make_header, Code, Fault, FrameHeader, FrameKind, Result, Trailer, FRAME_HEADER,
    MAGIC,
};

pub struct ArchiveWriter<W> {
    output: W,
    position: u64,
    schema: Schema,
    limits: Limits,
    index: Index,
    poisoned: bool,
}

impl<W: Write> ArchiveWriter<W> {
    pub fn new(mut output: W, schema: Schema, limits: Limits) -> Result<Self> {
        let bytes = schema.encode(&limits)?;
        let offset = MAGIC.len() as u64;
        let header = make_header(FrameKind::Schema, &bytes, offset)?;
        let end = offset + FRAME_HEADER as u64 + bytes.len() as u64;
        write_at(&mut output, &MAGIC, 0)?;
        write_at(&mut output, &header, offset)?;
        write_at(&mut output, &bytes, offset + FRAME_HEADER as u64)?;
        Ok(Self {
            output,
            position: end,
            schema,
            limits,
            index: Index::new(end),
            poisoned: false,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    pub fn append(&mut self, start: u64, count: u32, cells: &[Cell]) -> Result<Entry> {
        self.append_scaled(start, count, cells, &BTreeMap::new())
    }

    pub fn append_scaled(
        &mut self,
        start: u64,
        count: u32,
        cells: &[Cell],
        scales: &BTreeMap<u16, Scale>,
    ) -> Result<Entry> {
        self.ensure_active()?;
        let offset = self.position;
        let span = RowSpan::counted(start, u64::from(count), offset)?;
        let payload_offset = checked_end(offset, FRAME_HEADER)?;
        let payload = encode_group(
            &self.schema,
            span,
            cells,
            scales,
            &self.limits,
            payload_offset,
        )?;
        self.append_payload(payload, payload_offset)
    }

    pub fn append_sparse(&mut self, group: &SparseGroup) -> Result<Entry> {
        self.ensure_active()?;
        let payload_offset = checked_end(self.position, FRAME_HEADER)?;
        let payload = encode_sparse_group(&self.schema, group, &self.limits, payload_offset)?;
        self.append_payload(payload, payload_offset)
    }

    /// Append a kind-4 provenance frame (merge lineage) between the group
    /// region and the index. The payload is already encoded by
    /// [`super::provenance::ProvenanceCatalog::encode`].
    pub fn append_provenance(&mut self, payload: &[u8]) -> Result<()> {
        self.ensure_active()?;
        self.limits
            .check(Allocation::Frame, payload.len(), self.position)?;
        let offset = self.position;
        let header_bytes = make_header(FrameKind::Provenance, payload, offset)?;
        let header = FrameHeader::parse(&header_bytes, offset)?;
        self.poisoned = true;
        write_at(&mut self.output, &header_bytes, offset)?;
        write_at(&mut self.output, payload, header.payload_offset)?;
        self.position = header.end;
        self.poisoned = false;
        Ok(())
    }

    fn append_payload(&mut self, payload: Vec<u8>, payload_offset: u64) -> Result<Entry> {
        let offset = self.position;
        let header_bytes = make_header(FrameKind::Group, &payload, offset)?;
        let header = FrameHeader::parse(&header_bytes, offset)?;
        let stamp = GroupStamp::decode(&payload, payload_offset)?;
        let entry = Entry::new(header, stamp);
        self.index.push(entry, &self.limits, payload_offset)?;
        self.poisoned = true;
        write_at(&mut self.output, &header_bytes, offset)?;
        write_at(&mut self.output, &payload, payload_offset)?;
        self.position = header.end;
        self.poisoned = false;
        Ok(entry)
    }

    pub fn finish(mut self, indexed: bool) -> Result<W> {
        self.ensure_active()?;
        if indexed {
            self.index.finish(self.position)?;
            let payload = self.index.encode(&self.limits, self.position)?;
            self.limits
                .check(Allocation::Frame, payload.len(), self.position)?;
            let header = make_header(FrameKind::Index, &payload, self.position)?;
            let payload_offset = checked_end(self.position, FRAME_HEADER)?;
            let end = checked_end(payload_offset, payload.len())?;
            checked_end(end, crate::wire::TRAILER_LEN)?;
            let index_span = u32::try_from(end - self.position).map_err(|_| {
                Fault::new(
                    Code::Limit,
                    self.position,
                    "footer index span exceeds format",
                )
            })?;
            write_at(&mut self.output, &header, self.position)?;
            write_at(&mut self.output, &payload, payload_offset)?;
            let trailer = Trailer {
                index_offset: self.position,
                index_span,
            };
            write_at(&mut self.output, &trailer.encode(), end)?;
            self.position = end + crate::wire::TRAILER_LEN as u64;
        }
        self.output
            .flush()
            .map_err(|error| Fault::io(error, self.position))?;
        Ok(self.output)
    }

    fn ensure_active(&self) -> Result<()> {
        if self.poisoned {
            return Err(Fault::new(
                Code::State,
                self.position,
                "writer encountered a partial write",
            ));
        }
        Ok(())
    }
}
