use std::fmt;

use crate::rows::{Cell, Origin, RowSpan};
use crate::wire::{Code, Fault, Result};

use super::line::{decimal, Record};

pub struct TextCell(Cell);

impl fmt::Display for TextCell {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Cell::Absent => output.write_str("-"),
            Cell::Null => output.write_str("~"),
            Cell::Value(number) => write!(output, "{number}"),
        }
    }
}

pub fn format_cell(cell: Cell) -> impl fmt::Display {
    TextCell(cell)
}

pub fn parse_cell(text: &str, offset: u64) -> Result<Cell> {
    match text {
        "-" => Ok(Cell::Absent),
        "~" => Ok(Cell::Null),
        _ => decimal(text, offset).map(Cell::Value),
    }
}

pub(super) fn read_cell(row: &mut Record<'_>) -> Result<Cell> {
    let (text, offset) = row.raw()?;
    parse_cell(text, offset)
}

pub(super) fn read_span(row: &mut Record<'_>) -> Result<RowSpan> {
    let position = row.position();
    let start = row.number()?;
    let end = row.number()?;
    RowSpan::new(start, end)
        .map_err(|_| Fault::new(Code::Interval, position, "record has reversed row interval"))
}

pub(super) fn read_origin(row: &mut Record<'_>) -> Result<Origin> {
    let position = row.position();
    let offset = row.number()?;
    let end = row.number()?;
    let checksum = row.number()?;
    if end <= offset {
        return Err(Fault::new(Code::Export, position, "nonpositive source extent"));
    }
    Ok(Origin { offset, end, checksum })
}

pub(super) fn header(parts: &str, span: RowSpan, origin: Origin) -> String {
    format!(
        "{parts}\t{}\t{}\t{}\t{}\t{}",
        span.start(),
        span.end(),
        origin.offset,
        origin.end,
        origin.checksum,
    )
}
