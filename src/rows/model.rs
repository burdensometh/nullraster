use std::ops::Range;

use crate::wire::{Code, Fault, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cell {
    Absent,
    Null,
    Value(i64),
}

impl Cell {
    pub fn has_value(self) -> bool {
        matches!(self, Self::Value(_))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct RowSpan {
    start: u64,
    end: u64,
}

impl RowSpan {
    pub fn new(start: u64, end: u64) -> Result<Self> {
        if end < start {
            return Err(Fault::new(Code::Interval, 0, "range end precedes its start"));
        }
        Ok(Self { start, end })
    }

    pub fn counted(start: u64, count: u64, offset: u64) -> Result<Self> {
        let end = start.checked_add(count)
            .ok_or_else(|| Fault::new(Code::Interval, offset, "row range overflows"))?;
        Ok(Self { start, end })
    }

    pub fn start(self) -> u64 {
        self.start
    }

    pub fn end(self) -> u64 {
        self.end
    }

    pub fn count(self) -> u64 {
        self.end - self.start
    }

    pub fn is_empty(self) -> bool {
        self.start == self.end
    }

    pub fn contains(self, row: u64) -> bool {
        self.start <= row && row < self.end
    }

    pub fn intersection(self, other: Self) -> Option<Self> {
        let start = self.start.max(other.start);
        let end = self.end.min(other.end);
        (start < end).then_some(Self { start, end })
    }

    pub fn local(self, window: Self) -> Option<Range<usize>> {
        if self.start > window.start || self.end < window.end {
            return None;
        }
        let start = usize::try_from(window.start - self.start).ok()?;
        let end = usize::try_from(window.end - self.start).ok()?;
        Some(start..end)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    pub offset: u64,
    pub end: u64,
    pub checksum: u32,
}

impl Origin {
    pub fn span(self) -> u64 {
        self.end.saturating_sub(self.offset)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    span: RowSpan,
    origin: Origin,
    columns: Vec<u16>,
    cells: Vec<Cell>,
}

impl Batch {
    pub fn new(span: RowSpan, origin: Origin, columns: Vec<u16>, cells: Vec<Cell>) -> Result<Self> {
        let count = usize::try_from(span.count()).ok()
            .and_then(|count| count.checked_mul(columns.len()));
        if count != Some(cells.len()) {
            return Err(Fault::new(Code::Interval, origin.offset, "batch dimensions do not match cells"));
        }
        Ok(Self { span, origin, columns, cells })
    }

    pub fn columns(&self) -> &[u16] {
        &self.columns
    }

    pub fn span(&self) -> RowSpan {
        self.span
    }

    pub fn origin(&self) -> Origin {
        self.origin
    }

    pub fn width(&self) -> usize {
        self.columns.len()
    }

    pub fn row(&self, number: u64) -> Option<&[Cell]> {
        if !self.span.contains(number) {
            return None;
        }
        let dimension = self.width();
        let first = (number - self.span.start()) as usize * dimension;
        Some(&self.cells[first..first + dimension])
    }

    pub fn rows(&self) -> impl Iterator<Item = (u64, &[Cell])> {
        (self.span.start()..self.span.end()).map(|number| {
            (number, self.row(number).expect("number within batch range"))
        })
    }

    pub fn cells(&self) -> &[Cell] {
        &self.cells
    }

    pub fn into_cells(self) -> Vec<Cell> {
        self.cells
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Gap {
    pub span: RowSpan,
    pub origin: Origin,
    pub fault: Fault,
}

/// A decoded batch whose rows have been classified by an export filter.
///
/// `rows` has exactly one entry per row in [`FilteredBatch::span`], in row
/// order. `Some(cells)` is a delivered row carrying the requested projection
/// cells in manifest order; `None` is a row excluded by the filter conditions.
/// Rows that could not be judged because their group was damaged are reported
/// separately as [`Event::Gap`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilteredBatch {
    span: RowSpan,
    origin: Origin,
    columns: Vec<u16>,
    rows: Vec<Option<Vec<Cell>>>,
}

impl FilteredBatch {
    pub fn new(
        span: RowSpan,
        origin: Origin,
        columns: Vec<u16>,
        rows: Vec<Option<Vec<Cell>>>,
    ) -> Result<Self> {
        let count = usize::try_from(span.count())
            .map_err(|_| Fault::new(Code::Limit, origin.offset, "filtered batch row count cannot be represented"))?;
        if rows.len() != count {
            return Err(Fault::new(
                Code::Interval,
                origin.offset,
                "filtered batch dimensions do not match rows",
            ));
        }
        for row in rows.iter().flatten() {
            if row.len() != columns.len() {
                return Err(Fault::new(
                    Code::Interval,
                    origin.offset,
                    "filtered batch cell width disagrees with projection",
                ));
            }
        }
        Ok(Self { span, origin, columns, rows })
    }

    pub fn span(&self) -> RowSpan {
        self.span
    }

    pub fn origin(&self) -> Origin {
        self.origin
    }

    pub fn columns(&self) -> &[u16] {
        &self.columns
    }

    pub fn rows(&self) -> impl Iterator<Item = (u64, Option<&[Cell]>)> {
        let start = self.span.start();
        self.rows.iter().enumerate().map(move |(index, row)| {
            (start + index as u64, row.as_deref())
        })
    }

    pub fn entries(&self) -> &[Option<Vec<Cell>>] {
        &self.rows
    }

    pub fn delivered_count(&self) -> u64 {
        self.rows.iter().filter(|row| row.is_some()).count() as u64
    }

    pub fn excluded_count(&self) -> u64 {
        self.rows.iter().filter(|row| row.is_none()).count() as u64
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Data(Batch),
    Gap(Gap),
    Filtered(FilteredBatch),
}

impl Event {
    pub fn span(&self) -> RowSpan {
        match self {
            Self::Data(batch) => batch.span,
            Self::Gap(gap) => gap.span,
            Self::Filtered(batch) => batch.span,
        }
    }

    pub fn origin(&self) -> Origin {
        match self {
            Self::Data(batch) => batch.origin,
            Self::Gap(gap) => gap.origin,
            Self::Filtered(batch) => batch.origin,
        }
    }
}
