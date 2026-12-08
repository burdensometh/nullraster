use std::collections::BTreeMap;
use std::io::BufRead;

use crate::meter::{Allocation, Limits};
use crate::rows::{Cell, Column, RowSpan, Schema};
use crate::runs::Scale;
use crate::wire::{Code, Fault, Result, Version};

use super::exchange::take_record;
use super::line::{decimal, Lines, Record};
use super::text::read_cell;

#[derive(Debug)]
pub struct InputGroup {
    pub span: RowSpan,
    pub cells: Vec<Cell>,
    pub scales: BTreeMap<u16, Scale>,
}

pub struct TableReader<R> {
    input: Lines<R>,
    limits: Limits,
    schema: Schema,
    last_row: Option<u64>,
    groups: usize,
    failed: bool,
}

impl<R: BufRead> TableReader<R> {
    pub fn new(reader: R, limits: Limits) -> Result<Self> {
        let mut input = Lines::new(reader, &limits);
        let schema = read_schema(&mut input, &limits, "NRINPUT")?;
        Ok(Self { input, limits, schema, last_row: None, groups: 0, failed: false })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn next_group(&mut self) -> Result<Option<InputGroup>> {
        if self.failed {
            return Err(Fault::new(
                Code::State,
                self.input.offset(),
                "input table requires a fresh reader",
            ));
        }
        let result = self.read_group();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn read_group(&mut self) -> Result<Option<InputGroup>> {
        let Some(line) = self.input.next_line()? else {
            return Ok(None);
        };
        let offset = line.offset;
        self.limits.check(Allocation::Index, self.groups + 1, offset)?;
        let mut header = Record::new(line);
        header.expect("G")?;
        let start = header.number()?;
        let count: u32 = header.number()?;
        if count == 0 || self.last_row.is_some_and(|end| end > start) {
            return Err(Fault::new(
                Code::Interval,
                offset,
                "input group is empty, overlapping, or out of order",
            ));
        }
        self.limits.check_rows(count as usize, offset)?;
        let span = RowSpan::counted(start, u64::from(count), offset)?;
        let mut scales = BTreeMap::new();
        while !header.at_end() {
            let (field, position) = header.raw()?;
            let (column, factor) = field.split_once('=')
                .ok_or_else(|| Fault::new(Code::Scale, position, "multiplier must use id=factor"))?;
            let id = decimal(column, position)?;
            if self.schema.column(id).is_none() {
                return Err(Fault::new(Code::Column, position, "unknown scaled column"));
            }
            let factor_offset = position + column.len() as u64 + 1;
            let scale = Scale::new(decimal(factor, factor_offset)?, factor_offset)?;
            if self.schema.version == Version::V1 && scale != Scale::UNIT {
                return Err(Fault::new(Code::Scale, factor_offset, "version 1 uses unit scale"));
            }
            if scales.insert(id, scale).is_some() {
                return Err(Fault::new(Code::Duplicate, position, "repeated multiplier"));
            }
        }

        let width = self.schema.columns().len();
        let mut cells = Vec::new();
        let size = self.limits.cell_count(count as usize, width, offset)?;
        self.limits.reserve(Allocation::RowCells, &mut cells, size, offset)?;
        for expected in span.start()..span.end() {
            let mut row = take_record(&mut self.input)?;
            let offset = row.position();
            row.expect("D")?;
            if row.number::<u64>()? != expected {
                return Err(Fault::new(Code::Interval, offset, "input row number does not match group"));
            }
            for _ in 0..width {
                cells.push(read_cell(&mut row, self.schema.version.is_fixed_point())?);
            }
            row.end()?;
        }
        self.last_row = Some(span.end());
        self.groups += 1;
        Ok(Some(InputGroup { span, cells, scales }))
    }
}

#[derive(Debug)]
pub struct InputTable {
    pub schema: Schema,
    pub groups: Vec<InputGroup>,
}

pub fn read_table(reader: impl BufRead, limits: Limits) -> Result<InputTable> {
    let mut input = TableReader::new(reader, limits.clone())?;
    let mut groups = Vec::new();
    let mut cells = 0usize;
    while let Some(group) = input.next_group()? {
        cells = cells.saturating_add(group.cells.len());
        limits.check(Allocation::RowCells, cells, 0)?;
        groups.try_reserve(1).map_err(|_| Fault::new(
            Code::Limit,
            0,
            "cannot reserve buffered input groups",
        ))?;
        groups.push(group);
    }
    Ok(InputTable { schema: input.schema().clone(), groups })
}

pub(super) fn read_schema<R: BufRead>(input: &mut Lines<R>, limits: &Limits, tag: &str) -> Result<Schema> {
    let mut header = take_record(input)?;
    header.expect(tag)?;
    let offset = header.position();
    let version = Version::from_byte(header.number()?, offset)?;
    let count_offset = header.position();
    let count = header.number()?;
    header.end()?;
    let mut columns = Vec::new();
    limits.reserve(Allocation::Schema, &mut columns, count, count_offset)?;
    for _ in 0..count {
        let mut column = take_record(input)?;
        column.expect("C")?;
        let id = column.number()?;
        let (name, offset) = column.raw()?;
        if name.len() > 48 {
            return Err(Fault::new(Code::Schema, offset, "column name too long"));
        }
        column.end()?;
        columns.push(Column { id, name: name.to_owned() });
    }
    Schema::new(version, columns, limits)
}
