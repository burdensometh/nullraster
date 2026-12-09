use std::collections::BTreeMap;
use std::io::Write;

use super::{Entry, Index};
use super::repair::write_at;
use crate::meter::{Allocation, Limits};
use crate::rows::{encode_group, encode_sparse_group, Cell, GroupStamp, RowSpan, Schema, SparseGroup};
use crate::runs::Scale;
use crate::wire::{checked_end, make_header, Code, Fault, FrameHeader, FrameKind, Result, Trailer, FRAME_HEADER, MAGIC};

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

    /// Append a dense row block, automatically subdividing it into ordered
    /// contiguous groups so every encoded group payload stays within
    /// `Limits::frame_bytes`.
    ///
    /// Candidate slices are measured with the same encoder as ordinary writes,
    /// so the framing is exact. Every emitted group is encoded independently:
    /// it gets its own state runs and its delta chain restarts from an absolute
    /// token at the group's first value. A split boundary therefore never
    /// joins delta chains and never changes a reconstructed value; absolute row
    /// coordinates are carried by each group prefix.
    ///
    /// If the row at absolute coordinate `start + index` cannot be encoded even
    /// as a one-row group, the returned fault has `Code::Limit` and
    /// `Fault::offset` set to that absolute row number (not a byte offset).
    /// Planning finishes before any group is written.
    pub fn append_bounded(&mut self, start: u64, count: u32, cells: &[Cell]) -> Result<Vec<Entry>> {
        self.append_bounded_scaled(start, count, cells, &BTreeMap::new())
    }

    /// Scale-aware variant of [`ArchiveWriter::append_bounded`].
    pub fn append_bounded_scaled(
        &mut self,
        start: u64,
        count: u32,
        cells: &[Cell],
        scales: &BTreeMap<u16, Scale>,
    ) -> Result<Vec<Entry>> {
        self.ensure_active()?;
        let planned = plan_bounded_groups(&self.schema, start, count, cells, scales, &self.limits)?;
        let mut entries = Vec::with_capacity(planned.len());
        for group in planned {
            let payload_offset = checked_end(self.position, FRAME_HEADER)?;
            entries.push(self.append_payload(group.payload, payload_offset)?);
        }
        Ok(entries)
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
        let payload = encode_group(&self.schema, span, cells, scales, &self.limits, payload_offset)?;
        self.append_payload(payload, payload_offset)
    }

    pub fn append_sparse(&mut self, group: &SparseGroup) -> Result<Entry> {
        self.ensure_active()?;
        let payload_offset = checked_end(self.position, FRAME_HEADER)?;
        let payload = encode_sparse_group(&self.schema, group, &self.limits, payload_offset)?;
        self.append_payload(payload, payload_offset)
    }

    /// Append a sparse group, subdividing its row interval into contiguous
    /// frame-fitting chunks when the encoded payload would exceed
    /// `Limits::frame_bytes`. Segments are clipped at chunk boundaries and
    /// every chunk is encoded independently, mirroring
    /// [`ArchiveWriter::append_bounded`] for dense rows.
    pub fn append_sparse_bounded(&mut self, group: &SparseGroup) -> Result<Vec<Entry>> {
        self.ensure_active()?;
        let chunks = plan_sparse_chunks(&self.schema, group, &self.limits)?;
        let mut entries = Vec::with_capacity(chunks.len());
        for chunk in &chunks {
            entries.push(self.append_sparse(chunk)?);
        }
        Ok(entries)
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
            self.limits.check(Allocation::Frame, payload.len(), self.position)?;
            let header = make_header(FrameKind::Index, &payload, self.position)?;
            let payload_offset = checked_end(self.position, FRAME_HEADER)?;
            let end = checked_end(payload_offset, payload.len())?;
            checked_end(end, crate::wire::TRAILER_LEN)?;
            let index_span = u32::try_from(end - self.position)
                .map_err(|_| Fault::new(
                    Code::Limit,
                    self.position,
                    "footer index span exceeds format",
                ))?;
            write_at(&mut self.output, &header, self.position)?;
            write_at(&mut self.output, &payload, payload_offset)?;
            let trailer = Trailer {
                index_offset: self.position,
                index_span,
            };
            write_at(&mut self.output, &trailer.encode(), end)?;
            self.position = end + crate::wire::TRAILER_LEN as u64;
        }
        self.output.flush().map_err(|error| Fault::io(error, self.position))?;
        Ok(self.output)
    }

    fn ensure_active(&self) -> Result<()> {
        if self.poisoned {
            return Err(Fault::new(Code::State, self.position, "writer encountered a partial write"));
        }
        Ok(())
    }
}

/// One dense row slice that has already been encoded into a frame-fitting
/// group payload.
struct PlannedGroup {
    payload: Vec<u8>,
}

/// Partition a dense, row-major block into maximal contiguous chunks whose
/// independently encoded group payloads do not exceed `limits.frame_bytes`.
///
/// The whole block is returned as a single group whenever it already fits,
/// preserving the ordinary write path. Otherwise rows are added greedily: a
/// chunk grows until the next row would overflow the cap, and the overflowing
/// row starts the next chunk. A one-row chunk that still overflows is reported
/// as a limit fault anchored at that row's absolute coordinate.
fn plan_bounded_groups(
    schema: &Schema,
    start: u64,
    count: u32,
    cells: &[Cell],
    scales: &BTreeMap<u16, Scale>,
    limits: &Limits,
) -> Result<Vec<PlannedGroup>> {
    let width = schema.columns().len();
    let rows = usize::try_from(count)
        .map_err(|_| Fault::new(Code::Limit, start, "row count exceeds addressable rows"))?;
    let required = rows
        .checked_mul(width)
        .ok_or_else(|| Fault::new(Code::Limit, start, "dense row cell count overflows"))?;
    if cells.len() != required {
        return Err(Fault::new(Code::Interval, start, "row group dimensions do not match input"));
    }
    let whole_span = RowSpan::counted(start, u64::from(count), start)?;
    match encode_group(schema, whole_span, cells, scales, limits, 0) {
        Ok(payload) => return Ok(vec![PlannedGroup { payload }]),
        Err(fault) if !is_frame_cap_fault(&fault) => return Err(fault),
        Err(_) => {}
    }

    let mut planned = Vec::new();
    let mut begin = 0usize;
    while begin < rows {
        let absolute = absolute_row(start, begin)?;
        let row_start = begin
            .checked_mul(width)
            .ok_or_else(|| Fault::new(Code::Limit, absolute, "row cell offset overflows"))?;
        let singleton = &cells[row_start..row_start + width];
        let singleton_span = RowSpan::counted(absolute, 1, absolute)?;
        let singleton_payload = match encode_group(schema, singleton_span, singleton, scales, limits, 0) {
            Ok(payload) => payload,
            Err(fault) if is_frame_cap_fault(&fault) => {
                return Err(row_does_not_fit(absolute, limits.frame_bytes, &fault));
            }
            Err(fault) => return Err(fault),
        };

        let mut end = begin + 1;
        let mut payload = singleton_payload;
        while end < rows {
            let chunk_rows = end - begin + 1;
            let chunk_start_row = absolute_row(start, begin)?;
            let chunk_span = RowSpan::counted(chunk_start_row, chunk_rows as u64, chunk_start_row)?;
            let chunk_first = begin
                .checked_mul(width)
                .ok_or_else(|| Fault::new(Code::Limit, chunk_start_row, "row cell offset overflows"))?;
            let chunk_last = end
                .checked_mul(width)
                .ok_or_else(|| Fault::new(Code::Limit, chunk_start_row, "row cell offset overflows"))?;
            let chunk_cells = &cells[chunk_first..chunk_last + width];
            match encode_group(schema, chunk_span, chunk_cells, scales, limits, 0) {
                Ok(encoded) => {
                    end += 1;
                    payload = encoded;
                }
                Err(fault) if is_frame_cap_fault(&fault) => break,
                Err(fault) => return Err(fault),
            }
        }
        planned.push(PlannedGroup { payload });
        begin = end;
    }
    Ok(planned)
}

/// Partition a sparse group into maximal contiguous row-range chunks whose
/// encoded payloads fit the frame cap. Candidate length is found by binary
/// search over row counts; encoded size is monotone in the covered row prefix
/// (state sections and value tokens only grow, and a codec switch cannot
/// shrink the representation of earlier rows).
fn plan_sparse_chunks(
    schema: &Schema,
    group: &SparseGroup,
    limits: &Limits,
) -> Result<Vec<SparseGroup>> {
    let span = group.span();
    match encode_sparse_group(schema, group, limits, 0) {
        Ok(_) => return Ok(vec![group.clone()]),
        Err(fault) if !is_frame_cap_fault(&fault) => return Err(fault),
        Err(_) => {}
    }

    let mut chunks = Vec::new();
    let mut begin = span.start();
    while begin < span.end() {
        let remaining = usize::try_from(span.end() - begin)
            .map_err(|_| Fault::new(Code::Limit, begin, "sparse chunk length exceeds addressable rows"))?;
        let singleton_range = RowSpan::counted(begin, 1, begin)?;
        let singleton = group.clipped(singleton_range, schema, limits)?;
        if let Err(fault) = encode_sparse_group(schema, &singleton, limits, 0) {
            if is_frame_cap_fault(&fault) {
                return Err(row_does_not_fit(begin, limits.frame_bytes, &fault));
            }
            return Err(fault);
        }

        let mut best = 1usize;
        let mut low = 1usize;
        let mut high = remaining;
        while low <= high {
            let length = low + (high - low) / 2;
            let length_u64 = u64::try_from(length).map_err(|_| Fault::new(
                Code::Limit,
                begin,
                "sparse chunk length exceeds addressable rows",
            ))?;
            let range = RowSpan::counted(begin, length_u64, begin)?;
            let candidate = group.clipped(range, schema, limits)?;
            match encode_sparse_group(schema, &candidate, limits, 0) {
                Ok(_) => {
                    best = length;
                    low = length + 1;
                }
                Err(fault) if is_frame_cap_fault(&fault) => {
                    high = length - 1;
                }
                Err(fault) => return Err(fault),
            }
        }
        let best_u64 = u64::try_from(best)
            .map_err(|_| Fault::new(Code::Limit, begin, "sparse chunk length exceeds addressable rows"))?;
        let chunk_range = RowSpan::counted(begin, best_u64, begin)?;
        chunks.push(group.clipped(chunk_range, schema, limits)?);
        begin = begin
            .checked_add(best_u64)
            .ok_or_else(|| Fault::new(Code::Limit, begin, "absolute row coordinate overflows"))?;
    }
    Ok(chunks)
}

fn absolute_row(start: u64, index: usize) -> Result<u64> {
    start
        .checked_add(u64::try_from(index).map_err(|_| Fault::new(
            Code::Limit,
            start,
            "row index exceeds addressable coordinates",
        ))?)
        .ok_or_else(|| Fault::new(Code::Limit, start, "absolute row coordinate overflows"))
}

/// True for the cap enforced on encoded frame payloads by [`Limits`]. Other
/// `Code::Limit` failures (row, cell, column or group quotas) must propagate
/// unchanged instead of triggering a split.
fn is_frame_cap_fault(fault: &Fault) -> bool {
    fault.code == Code::Limit && fault.detail.contains("frame payload")
}

fn row_does_not_fit(row: u64, cap: usize, cause: &Fault) -> Fault {
    Fault::new(
        Code::Limit,
        row,
        format!(
            "absolute row {row} cannot be encoded in a group within the frame payload limit of {cap} bytes; {}",
            cause.detail
        ),
    )
}
