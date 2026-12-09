use std::collections::BTreeMap;
use std::iter::{ExactSizeIterator, FusedIterator};
use std::ops::Range;

use crate::meter::{Allocation, Limits};
use crate::runs::Scale;
use crate::wire::{Code, Fault, Result};

use super::{Cell, RowSpan, Schema};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Segment {
    pub start: u64,
    pub end: u64,
    pub cell: Cell,
}

impl Segment {
    pub fn new(span: RowSpan, cell: Cell) -> Self {
        Self {
            start: span.start(),
            end: span.end(),
            cell,
        }
    }
}

#[derive(Debug, Clone)]
struct SparseColumn {
    scale: Scale,
    segments: Vec<Segment>,
}

#[derive(Debug, Clone)]
pub struct SparseGroup {
    span: RowSpan,
    columns: BTreeMap<u16, SparseColumn>,
    segments: usize,
}

impl SparseGroup {
    pub fn new(span: RowSpan, limits: &Limits) -> Result<Self> {
        if span.is_empty() {
            return Err(Fault::new(
                Code::Interval,
                0,
                "sparse row group is empty",
            ));
        }
        let count = usize::try_from(span.count())
            .map_err(|_| Fault::new(Code::Limit, 0, "too many sparse input rows"))?;
        limits.check_rows(count, 0)?;
        Ok(Self {
            span,
            columns: BTreeMap::new(),
            segments: 0,
        })
    }

    pub fn span(&self) -> RowSpan {
        self.span
    }

    /// Return an independent group covering exactly the half-open row range
    /// `range` (which must lie inside this group). Explicit segments are cut
    /// at the range edges; segments with no overlap are dropped. The resulting
    /// group encodes its own state runs and delta state, so a split boundary
    /// never joins chains between chunks.
    pub fn clipped(
        &self,
        range: RowSpan,
        schema: &Schema,
        limits: &Limits,
    ) -> Result<SparseGroup> {
        if self.span.local(range).is_none() {
            return Err(Fault::new(Code::Interval, range.start(), "clip range leaves sparse group"));
        }
        let mut clipped = SparseGroup::new(range, limits)?;
        for (&id, column) in &self.columns {
            let mut segments = Vec::new();
            for segment in &column.segments {
                let start = segment.start.max(range.start());
                let end = segment.end.min(range.end());
                if start < end {
                    segments.push(Segment::new(RowSpan::new(start, end)?, segment.cell));
                }
            }
            if !segments.is_empty() {
                clipped.insert_column(id, column.scale, segments, schema, limits)?;
            }
        }
        Ok(clipped)
    }

    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    pub fn segments(&self) -> usize {
        self.segments
    }

    pub fn insert_column(
        &mut self,
        id: u16,
        scale: Scale,
        segments: Vec<Segment>,
        schema: &Schema,
        limits: &Limits,
    ) -> Result<()> {
        if schema.column(id).is_none() {
            return Err(Fault::new(
                Code::Column,
                0,
                format!("sparse input has no column {id}"),
            ));
        }
        if self.columns.contains_key(&id) {
            return Err(Fault::new(
                Code::Duplicate,
                0,
                "sparse input assigns a column twice",
            ));
        }
        limits.check(Allocation::Columns, self.columns.len() + 1, 0)?;
        let total = self.segments.checked_add(segments.len())
            .ok_or_else(|| Fault::new(Code::Limit, 0, "sparse segment count overflows"))?;
        limits.check(Allocation::RowCells, total, 0)?;
        verify_segments(self.span, &segments)?;
        self.columns.insert(id, SparseColumn { scale, segments });
        self.segments = total;
        Ok(())
    }

    pub fn projected_column(&self, id: u16, range: RowSpan) -> Result<SparseCells<'_>> {
        if self.span.local(range).is_none() {
            return Err(Fault::new(
                Code::Interval,
                0,
                "sparse window falls outside its group",
            ));
        }
        let segments = self.columns.get(&id)
            .map(|column| column.segments.as_slice())
            .unwrap_or_default();
        Ok(SparseCells::new(segments, range))
    }

    pub(super) fn columns(&self) -> impl Iterator<Item = (u16, Scale, SparseSegments<'_>)> + '_ {
        self.columns.iter().filter_map(move |(&id, column)| {
            if column.segments.is_empty() {
                return None;
            }
            Some((id, column.scale, SparseSegments::new(&column.segments, self.span)))
        })
    }
}

fn verify_segments(span: RowSpan, segments: &[Segment]) -> Result<()> {
    let mut position = span.start();
    for segment in segments {
        if segment.start < position || segment.start >= segment.end || segment.end > span.end() {
            return Err(Fault::new(
                Code::Interval,
                0,
                "segment intersects another segment or leaves the group",
            ));
        }
        if segment.cell == Cell::Absent {
            return Err(Fault::new(
                Code::Run,
                0,
                "sparse input uses omitted ranges for absent cells",
            ));
        }
        position = segment.end;
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct SparseCells<'a> {
    segments: &'a [Segment],
    range: Range<u64>,
}

impl<'a> SparseCells<'a> {
    fn new(segments: &'a [Segment], span: RowSpan) -> Self {
        let first = segments.partition_point(|segment| segment.end <= span.start());
        Self {
            segments: &segments[first..],
            range: span.start()..span.end(),
        }
    }
}

impl Iterator for SparseCells<'_> {
    type Item = Cell;

    fn next(&mut self) -> Option<Self::Item> {
        let row = self.range.next()?;
        while self.segments.first().is_some_and(|segment| segment.end <= row) {
            self.segments = &self.segments[1..];
        }
        Some(self.segments.first()
            .filter(|segment| segment.start <= row)
            .map(|segment| segment.cell)
            .unwrap_or(Cell::Absent))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = (self.range.end - self.range.start) as usize;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for SparseCells<'_> {}
impl FusedIterator for SparseCells<'_> {}

#[derive(Clone)]
pub(super) struct SparseSegments<'a> {
    segments: &'a [Segment],
    position: u64,
    end: u64,
}

impl<'a> SparseSegments<'a> {
    fn new(segments: &'a [Segment], span: RowSpan) -> Self {
        Self {
            segments,
            position: span.start(),
            end: span.end(),
        }
    }
}

impl Iterator for SparseSegments<'_> {
    type Item = (Cell, u64);

    fn next(&mut self) -> Option<Self::Item> {
        if self.position == self.end {
            return None;
        }
        let (cell, next) = match self.segments.first() {
            Some(segment) if segment.start == self.position => {
                let result = (segment.cell, segment.end);
                self.segments = &self.segments[1..];
                result
            }
            Some(segment) => (Cell::Absent, segment.start),
            None => (Cell::Absent, self.end),
        };
        let length = next - self.position;
        self.position = next;
        Some((cell, length))
    }
}

impl FusedIterator for SparseSegments<'_> {}
