use std::collections::{BTreeMap, BTreeSet};

use super::{Batch, Cell, Origin, Projection, RowSpan, Schema, SparseGroup};
use crate::meter::{Allocation, Budget, Counter, Footprint, Limits, Metrics, WorkKind};
use crate::runs::{encode_column, Codec, ColumnEncoding, ColumnReader, RepeatedColumn, RunReader, Scale, ValueReader};
use crate::wire::{crc32, Code, Cursor, Fault, Frame, Result};

pub const GROUP_PREFIX: usize = 20;
const COLUMN_HEADER: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupStamp {
    pub span: RowSpan,
    pub count: usize,
    pub columns: usize,
}

impl GroupStamp {
    pub fn decode(bytes: &[u8], offset: u64) -> Result<Self> {
        let mut cursor = Cursor::new(bytes, offset)?;
        let start = cursor.u64()?;
        let count = cursor.u32()?;
        let columns = cursor.u16()?;
        cursor.zero(2, Code::Header)?;
        if cursor.u32()? != crc32(&bytes[..16]) {
            return Err(Fault::new(Code::Header, offset + 16, "row group prefix CRC mismatch"));
        }
        if count == 0 {
            return Err(Fault::new(Code::Interval, offset + 8, "group must contain rows"));
        }
        Ok(Self {
            span: RowSpan::counted(start, u64::from(count), offset)?,
            count: count as usize,
            columns: usize::from(columns),
        })
    }

    fn encode(self, output: &mut Vec<u8>, offset: u64) -> Result<()> {
        let count = u32::try_from(self.count)
            .map_err(|_| Fault::new(Code::Limit, offset + 8, "row count exceeds format"))?;
        let columns = u16::try_from(self.columns)
            .map_err(|_| Fault::new(Code::Limit, offset + 12, "column count exceeds format"))?;
        output.extend_from_slice(&self.span.start().to_le_bytes());
        output.extend_from_slice(&count.to_le_bytes());
        output.extend_from_slice(&columns.to_le_bytes());
        output.extend_from_slice(&[0, 0]);
        let crc = crc32(&output[..16]);
        output.extend_from_slice(&crc.to_le_bytes());
        Ok(())
    }
}

pub fn encode_group(
    schema: &Schema,
    span: RowSpan,
    dense: &[Cell],
    scales: &BTreeMap<u16, Scale>,
    limits: &Limits,
    offset: u64,
) -> Result<Vec<u8>> {
    let row_count = usize::try_from(span.count())
        .map_err(|_| Fault::new(Code::Limit, offset, "row count overflows"))?;
    limits.check_rows(row_count, offset)?;
    let width = schema.columns().len();
    limits.check(Allocation::Schema, width, offset)?;
    let required_cells = limits.cell_count(row_count, width, offset)?;
    if row_count == 0 || dense.len() != required_cells {
        return Err(Fault::new(Code::Interval, offset, "row group dimensions do not match input"));
    }
    for &id in scales.keys() {
        if schema.column(id).is_none() {
            return Err(Fault::new(Code::Column, offset, "scale requested for unknown column"));
        }
    }
    let included = (0..width).filter(|&position| {
        dense.chunks_exact(width).any(|row| row[position] != Cell::Absent)
    });
    let columns = included.clone().count();
    limits.check(Allocation::Columns, columns, offset)?;
    let mut output = Vec::new();
    limits.reserve(Allocation::Frame, &mut output, GROUP_PREFIX, offset)?;
    GroupStamp { span, count: row_count, columns }.encode(&mut output, offset)?;
    for position in included {
        let id = schema.columns()[position].id;
        let scale = scales.get(&id).copied().unwrap_or(Scale::UNIT);
        let content = dense.chunks_exact(width).map(|row| row[position]);
        let column_offset = crate::wire::checked_end(offset, output.len())?;
        let encoded = encode_column(content, scale, schema.version, limits, column_offset)?;
        write_column(&mut output, id, encoded, limits, column_offset)?;
    }
    Ok(output)
}

pub fn encode_sparse_group(
    schema: &Schema,
    group: &SparseGroup,
    limits: &Limits,
    offset: u64,
) -> Result<Vec<u8>> {
    let span = group.span();
    let count = usize::try_from(span.count())
        .map_err(|_| Fault::new(Code::Limit, offset, "sparse group length exceeds addressable rows"))?;
    limits.check_rows(count, offset)?;
    limits.check(Allocation::RowCells, group.segments(), offset)?;
    let columns = group.columns().count();
    limits.check(Allocation::Columns, columns, offset)?;
    let mut output = Vec::new();
    limits.reserve(Allocation::Frame, &mut output, GROUP_PREFIX, offset)?;
    GroupStamp { span, count, columns }.encode(&mut output, offset)?;
    for (id, scale, segments) in group.columns() {
        let position = crate::wire::checked_end(offset, output.len())?;
        if schema.column(id).is_none() {
            return Err(Fault::new(Code::Column, position, "column not defined by writer schema"));
        }
        let mut writer = RepeatedColumn::new(schema.version, scale, limits.clone(), position)?
            .prefer_deltas(segments.clone())?;
        for (cell, count) in segments {
            writer.append(cell, count)?;
        }
        write_column(&mut output, id, writer.finish()?, limits, position)?;
    }
    Ok(output)
}

fn write_column(
    output: &mut Vec<u8>,
    id: u16,
    encoded: ColumnEncoding,
    limits: &Limits,
    column_offset: u64,
) -> Result<()> {
    let state_len = u32::try_from(encoded.states.len())
        .map_err(|_| Fault::new(Code::Limit, column_offset, "state section too long"))?;
    let value_len = u32::try_from(encoded.values.len())
        .map_err(|_| Fault::new(Code::Limit, column_offset, "value section too long"))?;
    let size = COLUMN_HEADER.saturating_add(encoded.states.len()).saturating_add(encoded.values.len());
    limits.reserve(Allocation::Frame, output, size, column_offset)?;
    let (flags, factor) = encoded.scale.wire_fields();
    output.extend_from_slice(&id.to_le_bytes());
    output.push(encoded.codec as u8);
    output.push(flags);
    output.extend_from_slice(&factor.to_le_bytes());
    output.extend_from_slice(&state_len.to_le_bytes());
    output.extend_from_slice(&value_len.to_le_bytes());
    output.extend_from_slice(&encoded.states);
    output.extend_from_slice(&encoded.values);
    Ok(())
}

pub fn decode_group(
    frame: &Frame,
    stamp: GroupStamp,
    schema: &Schema,
    plan: &Projection,
    window: RowSpan,
    limits: &Limits,
    budget: &mut Budget,
    metrics: &mut Metrics,
) -> Result<Batch> {
    budget.charge(
        WorkKind::Checksum,
        frame.payload.len() as u64,
        frame.header.payload_offset,
    )?;
    frame.verify()?;
    let offset = frame.header.payload_offset;
    limits.check_rows(stamp.count, offset + 8)?;
    limits.check(Allocation::Columns, stamp.columns, offset + 12)?;
    let width = plan.width();
    let wanted = stamp.span.local(window)
        .ok_or_else(|| Fault::new(Code::Interval, offset, "window does not belong to group"))?;
    // Decode effort is bounded by the distinct source columns feeding the
    // projection, not by how many output slots repeat each of them. The cell
    // quota and projection work therefore count each source column only once
    // per row, even when its ID occupies several output slots.
    let decoded_count = limits.cell_count(wanted.len(), plan.source_width(), offset + 8)?;
    budget.charge(WorkKind::Projection, decoded_count as u64, offset + 8)?;
    metrics.observe_cells(decoded_count);
    // The single row buffer still holds one cell per projected slot per row,
    // so repeated columns and output slot ordering are preserved exactly;
    // cells for an omitted source column stay in their absent initial state.
    // Its size is a working-memory concern, bounded by --max-working, while
    // the decode quota above (--max-cells) is shared across repeated slots.
    let cells_count = wanted.len().checked_mul(width)
        .ok_or_else(|| Fault::new(Code::Limit, offset + 8, "cell count overflow"))?;
    let footprint = Footprint::decode(frame.payload.len(), cells_count, offset + 8)?;
    let bytes = footprint.validate(limits.working_bytes, offset + 8)?;
    metrics.observe_working_set(bytes);
    let mut dense = Vec::new();
    dense.try_reserve_exact(cells_count)
        .map_err(|_| Fault::new(Code::Limit, offset + 8, "could not reserve row cells"))?;
    dense.resize(cells_count, Cell::Absent);
    let mut input = Cursor::new(&frame.payload, offset)?;
    input.bytes(GROUP_PREFIX)?;
    let mut seen = BTreeSet::new();
    for _ in 0..stamp.columns {
        let column_offset = input.offset();
        budget.charge(WorkKind::Column, 1, column_offset)?;
        let id = input.u16()?;
        if schema.column(id).is_none() {
            return Err(Fault::new(Code::Column, column_offset, "column ID missing from schema"));
        }
        if !seen.insert(id) {
            return Err(Fault::new(Code::Duplicate, column_offset, "column occurs twice in group"));
        }
        let codec = Codec::decode(input.u8()?, schema.version, column_offset + 2)?;
        let flags = input.u8()?;
        let scale = Scale::decode(flags, input.i32()?, schema.version, column_offset + 3)?;
        let state_length = input.u32()? as usize;
        let value_length = input.u32()? as usize;
        let states = input.section(state_length)?;
        let values = input.section(value_length)?;
        let slots = plan.slots(id);
        let selected = if slots.is_empty() {
            0..0
        } else {
            wanted.clone()
        };
        let reader = ColumnReader {
            runs: RunReader::new(states, stamp.count),
            values: ValueReader::new(values, codec, scale),
        };
        reader.visit(budget, selected, |row, cell| {
            let base = (row - wanted.start) * width;
            for &slot in slots {
                dense[base + slot] = cell;
            }
        })?;
        metrics.add(Counter::RawCells, stamp.count as u64);
    }
    input.end()?;
    let origin = Origin {
        offset: frame.header.offset,
        end: frame.header.end,
        checksum: frame.header.checksum,
    };
    let batch = Batch::new(window, origin, plan.ids().to_vec(), dense)?;
    metrics.add(Counter::DeliveredCells, decoded_count as u64);
    metrics.add(Counter::DeliveredRows, window.count());
    Ok(batch)
}
