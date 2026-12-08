use crate::meter::Limits;
use crate::rows::{Cell, Combine, Filter, Origin, RowSpan};
use crate::wire::{Code, Fault, Result};

use super::exchange::Manifest;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ColumnAudit {
    pub absent: u64,
    pub null: u64,
    pub values: u64,
    pub minimum: Option<i64>,
    pub maximum: Option<i64>,
}

impl ColumnAudit {
    fn add(&mut self, cell: Cell) {
        match cell {
            Cell::Absent => self.absent += 1,
            Cell::Null => self.null += 1,
            Cell::Value(value) => {
                self.values += 1;
                self.minimum = Some(self.minimum.map(|other| other.min(value)).unwrap_or(value));
                self.maximum = Some(self.maximum.map(|other| other.max(value)).unwrap_or(value));
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub events: u64,
    pub rows: u64,
    pub lost: u64,
    /// Rows inside valid batches that failed the export filter and were
    /// emitted as `X` records.
    pub excluded: u64,
    pub digest: u64,
    pub columns: Vec<ColumnAudit>,
}

#[derive(Debug, Clone, Copy)]
struct Pending {
    cursor: u64,
    end: u64,
}

pub struct DeliveryAudit {
    manifest: Manifest,
    summary: Summary,
    bytes_end: Option<u64>,
    logical_end: Option<u64>,
    pending: Option<Pending>,
    limits: Limits,
}

impl DeliveryAudit {
    pub fn new(manifest: Manifest, limits: Limits) -> Result<Self> {
        manifest.validate(&limits)?;
        let mut output = Self {
            summary: Summary {
                events: 0,
                rows: 0,
                lost: 0,
                excluded: 0,
                digest: 0xcbf2_9ce4_8422_2325,
                columns: vec![ColumnAudit::default(); manifest.columns.len()],
            },
            manifest,
            bytes_end: None,
            logical_end: None,
            pending: None,
            limits,
        };
        output.hash_manifest();
        Ok(output)
    }

    fn hash_manifest(&mut self) {
        self.byte(self.manifest.version.byte());
        self.number(self.manifest.columns.len() as u64);
        let window = self.manifest.requested;
        match window {
            None => self.byte(0),
            Some(span) => {
                self.byte(1);
                self.number(span.start());
                self.number(span.end());
            }
        }
        for index in 0..self.manifest.columns.len() {
            let column = &self.manifest.columns[index];
            let mut digest = self.summary.digest;
            for byte in column.id.to_le_bytes().into_iter().chain(column.name.bytes()).chain([0]) {
                digest = fnv(digest, byte);
            }
            self.summary.digest = digest;
        }
        // Without a filter the digest stays exactly the baseline manifest
        // hash; the filter descriptor is appended only when one is present.
        let filter = self.manifest.filter.clone();
        if let Some(filter) = &filter {
            self.byte(1);
            self.hash_filter(filter);
        }
    }

    fn hash_filter(&mut self, filter: &Filter) {
        self.byte(match filter.combine {
            Combine::Intersection => 0,
            Combine::Union => 1,
        });
        self.number(filter.conditions.len() as u64);
        for condition in &filter.conditions {
            self.byte(condition.kind.tag());
            self.number(u64::from(condition.column));
            self.number(condition.threshold as u64);
        }
    }

    fn byte(&mut self, byte: u8) {
        self.summary.digest = fnv(self.summary.digest, byte);
    }

    fn number(&mut self, number: u64) {
        for byte in number.to_le_bytes() {
            self.byte(byte);
        }
    }

    fn extent(&mut self, kind: u8, span: RowSpan, origin: Origin, at: u64) -> Result<()> {
        if self.pending.is_some() {
            return Err(Fault::new(Code::Export, at, "previous batch still expects rows"));
        }
        if span.is_empty() || self.logical_end.is_some_and(|end| end > span.start()) {
            return Err(Fault::new(Code::Interval, at, "records overlap or have an empty range"));
        }
        if self.manifest.requested.is_some_and(|range| range.intersection(span) != Some(span)) {
            return Err(Fault::new(Code::Interval, at, "record escapes requested slice"));
        }
        if origin.end <= origin.offset || self.bytes_end.is_some_and(|end| origin.offset < end) {
            return Err(Fault::new(Code::Export, at, "source extents are empty or out of order"));
        }
        if self.summary.events >= self.limits.groups as u64 {
            return Err(Fault::new(Code::Limit, at, "too many exchange events"));
        }
        self.summary.events += 1;
        self.logical_end = Some(span.end());
        self.bytes_end = Some(origin.end);
        self.byte(kind);
        self.number(span.start());
        self.number(span.end());
        self.number(origin.offset);
        self.number(origin.end);
        self.number(u64::from(origin.checksum));
        Ok(())
    }

    pub fn begin_rows(&mut self, span: RowSpan, origin: Origin, at: u64) -> Result<()> {
        let count = usize::try_from(span.count())
            .map_err(|_| Fault::new(Code::Limit, at, "record row count cannot be represented"))?;
        self.limits.check_rows(count, at)?;
        self.limits.cell_count(count, self.manifest.columns.len(), at)?;
        self.extent(b'B', span, origin, at)?;
        self.pending = Some(Pending { cursor: span.start(), end: span.end() });
        Ok(())
    }

    pub fn row(&mut self, number: u64, cells: &[Cell], at: u64) -> Result<()> {
        let pending = self.pending
            .ok_or_else(|| Fault::new(Code::Export, at, "row appears outside a batch"))?;
        if pending.cursor != number {
            return Err(Fault::new(Code::Interval, at, "row number does not follow batch interval"));
        }
        if cells.len() != self.manifest.columns.len() {
            return Err(Fault::new(Code::Export, at, "row width disagrees with projection"));
        }
        let mut first = std::collections::BTreeMap::new();
        for (column, &cell) in self.manifest.columns.iter().zip(cells) {
            if let Some(prior) = first.insert(column.id, cell) {
                if prior != cell {
                    return Err(Fault::new(Code::Export, at, "duplicate projection cells disagree"));
                }
            }
        }
        self.byte(b'D');
        self.number(number);
        for (index, &cell) in cells.iter().enumerate() {
            self.summary.columns[index].add(cell);
            match cell {
                Cell::Absent => self.byte(0),
                Cell::Null => self.byte(1),
                Cell::Value(value) => {
                    self.byte(2);
                    self.number(value as u64);
                }
            }
        }
        self.summary.rows += 1;
        let cursor = pending.cursor + 1;
        self.pending = (cursor < pending.end).then_some(Pending { cursor, end: pending.end });
        Ok(())
    }

    /// Account for a row that was present in a valid batch but excluded by
    /// the export filter. The row position is covered by the batch extent and
    /// is hashed into the digest as an `X` record.
    pub fn excluded_row(&mut self, number: u64, at: u64) -> Result<()> {
        let pending = self.pending
            .ok_or_else(|| Fault::new(Code::Export, at, "excluded row appears outside a batch"))?;
        if pending.cursor != number {
            return Err(Fault::new(Code::Interval, at, "excluded row number does not follow batch interval"));
        }
        self.byte(b'X');
        self.number(number);
        self.summary.excluded += 1;
        let cursor = pending.cursor + 1;
        self.pending = (cursor < pending.end).then_some(Pending { cursor, end: pending.end });
        Ok(())
    }

    pub fn gap(&mut self, span: RowSpan, origin: Origin, fault: &Fault, at: u64) -> Result<()> {
        if fault.offset < origin.offset || fault.offset > origin.end {
            return Err(Fault::new(Code::Export, at, "gap fault offset escapes source extent"));
        }
        self.extent(b'G', span, origin, at)?;
        for byte in fault.code.name().bytes().chain([0]) {
            self.byte(byte);
        }
        self.number(fault.offset);
        self.summary.lost += span.count();
        Ok(())
    }

    pub fn summary(&self, offset: u64) -> Result<&Summary> {
        if self.pending.is_some() {
            return Err(Fault::new(
                Code::Truncated,
                offset,
                "batch ended before declared rows were supplied",
            ));
        }
        Ok(&self.summary)
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }
}

fn fnv(state: u64, byte: u8) -> u64 {
    (state ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
}
