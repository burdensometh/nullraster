use std::io::{BufRead, Write};

use crate::archive::ArchiveWriter;
use crate::meter::{Allocation, Limits};
use crate::rows::{RowSpan, Schema, Segment, SparseGroup};
use crate::runs::Scale;
use crate::wire::{Code, Fault, Result, Version};

use super::exchange::take_record;
use super::input::read_schema;
use super::line::{Lines, Record};
use super::text::{read_cell, read_span};

pub struct SparseTableReader<R> {
    input: Lines<R>,
    limits: Limits,
    schema: Schema,
    last_end: Option<u64>,
    groups: usize,
    stopped: bool,
}

impl<R: BufRead> SparseTableReader<R> {
    pub fn new(source: R, limits: Limits) -> Result<Self> {
        let mut input = Lines::new(source, &limits);
        let schema = read_schema(&mut input, &limits, "NRSPARSE")?;
        Ok(Self {
            input,
            limits,
            schema,
            last_end: None,
            groups: 0,
            stopped: false,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn next_group(&mut self) -> Result<Option<SparseGroup>> {
        if self.stopped {
            return Err(Fault::new(
                Code::State,
                self.input.offset(),
                "sparse text reader encountered a terminal error",
            ));
        }
        let result = self.read_group();
        if result.is_err() {
            self.stopped = true;
        }
        result
    }

    fn read_group(&mut self) -> Result<Option<SparseGroup>> {
        let Some(line) = self.input.next_line()? else {
            return Ok(None);
        };
        let offset = line.offset;
        self.limits.check(Allocation::Index, self.groups + 1, offset)?;
        let mut header = Record::new(line);
        header.expect("G")?;
        let span = read_span(&mut header)?;
        let fields = header.number()?;
        header.end()?;
        if self.last_end.is_some_and(|end| end > span.start()) {
            return Err(Fault::new(Code::Interval, offset, "sparse groups overlap"));
        }
        self.limits.check(Allocation::Columns, fields, offset)?;
        if fields > self.schema.columns().len() {
            return Err(Fault::new(
                Code::Column,
                offset,
                "sparse group declares more columns than the schema",
            ));
        }
        let mut group = SparseGroup::new(span, &self.limits).map_err(|fault| relocate(fault, offset))?;
        for _ in 0..fields {
            read_column(&mut self.input, &self.schema, &self.limits, &mut group)?;
        }
        self.last_end = Some(span.end());
        self.groups += 1;
        Ok(Some(group))
    }
}

fn read_column<R: BufRead>(
    input: &mut Lines<R>,
    schema: &Schema,
    limits: &Limits,
    group: &mut SparseGroup,
) -> Result<()> {
    let mut record = take_record(input)?;
    let offset = record.position();
    record.expect("C")?;
    let id = record.number()?;
    if schema.column(id).is_none() {
        return Err(Fault::new(Code::Column, offset, "sparse column is outside the schema"));
    }
    let scale_offset = record.position();
    let scale = Scale::new(record.number()?, scale_offset)?;
    if schema.version == Version::V1 && scale != Scale::UNIT {
        return Err(Fault::new(Code::Scale, scale_offset, "version 1 uses unit scale"));
    }
    let count: usize = record.number()?;
    record.end()?;
    let potential = group.segments().checked_add(count)
        .ok_or_else(|| Fault::new(Code::Limit, offset, "sparse segment count overflows"))?;
    limits.check(Allocation::RowCells, potential, offset)?;
    if count as u64 > group.span().count() {
        return Err(Fault::new(Code::Run, offset, "too many segments for row count"));
    }
    let mut segments = Vec::new();
    limits.reserve(Allocation::RowCells, &mut segments, count, offset)?;
    let mut least = group.span().start();
    for _ in 0..count {
        let (number, segment) = read_segment(input, group.span(), least, scale, schema.version.is_fixed_point())?;
        least = number;
        segments.push(segment);
    }
    group.insert_column(id, scale, segments, schema, limits)
        .map_err(|fault| relocate(fault, offset))
}

fn read_segment<R: BufRead>(
    input: &mut Lines<R>,
    allowed: RowSpan,
    least: u64,
    scale: Scale,
    fixed_point: bool,
) -> Result<(u64, Segment)> {
    let mut record = take_record(input)?;
    let offset = record.position();
    record.expect("S")?;
    let span = read_span(&mut record)?;
    if span.start() < least || span.is_empty() || allowed.intersection(span) != Some(span) {
        return Err(Fault::new(Code::Interval, offset, "segment overlaps or leaves its group"));
    }
    let cell_offset = record.position();
    let cell = read_cell(&mut record, fixed_point)?;
    record.end()?;
    match cell {
        crate::rows::Cell::Absent => {
            return Err(Fault::new(Code::Run, cell_offset, "absent range is implicit"));
        }
        crate::rows::Cell::Null => {}
        crate::rows::Cell::Value(value) | crate::rows::Cell::Fixed(value) => {
            scale.inverse(value, cell_offset)?;
        }
    }
    Ok((span.end(), Segment::new(span, cell)))
}

fn relocate(mut fault: Fault, offset: u64) -> Fault {
    fault.offset = offset;
    fault
}

pub fn pack_sparse<R: BufRead, W: Write>(source: R, target: W, limits: Limits, indexed: bool) -> Result<W> {
    let mut reader = SparseTableReader::new(source, limits.clone())?;
    let mut writer = ArchiveWriter::new(target, reader.schema().clone(), limits)?;
    while let Some(group) = reader.next_group()? {
        writer.append_sparse(&group)?;
    }
    writer.finish(indexed)
}
