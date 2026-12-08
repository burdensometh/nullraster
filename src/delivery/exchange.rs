use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufRead, Write};

use crate::meter::{Allocation, Budget, Footprint, Limits, WorkKind};
use crate::rows::{parse_descriptor, Batch, Cell, Event, Filter, FilteredBatch, Gap, RowSpan, Schema};
use crate::wire::{Code, Fault, Result, Version};

use super::audit::{DeliveryAudit, Summary};
use super::line::{decimal, emit, Lines, Record};
use super::text::{format_cell, header, read_cell, read_origin, read_span};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedColumn {
    pub id: u16,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub version: Version,
    pub requested: Option<RowSpan>,
    pub columns: Vec<ProjectedColumn>,
    /// Filter applied during export. Filter columns need not be among
    /// `columns`; when absent the exchange contains only delivered `D` and
    /// damaged `G` records.
    pub filter: Option<Filter>,
}

impl Manifest {
    pub fn from_schema(
        schema: &Schema,
        ids: &[u16],
        requested: Option<RowSpan>,
        filter: Option<Filter>,
        limits: &Limits,
    ) -> Result<Self> {
        let mut columns = Vec::new();
        limits.reserve(Allocation::Columns, &mut columns, ids.len(), 0)?;
        for &id in ids {
            let column = schema.column(id)
                .ok_or_else(|| Fault::new(Code::Column, 0, "projection contains unknown column"))?;
            columns.push(ProjectedColumn { id, name: column.name.clone() });
        }
        let manifest = Self { version: schema.version, requested, columns, filter };
        manifest.validate(limits)?;
        Ok(manifest)
    }

    pub(super) fn validate(&self, limits: &Limits) -> Result<()> {
        limits.check(Allocation::Columns, self.columns.len(), 0)?;
        let mut names_by_id = BTreeMap::new();
        let mut ids_by_name = BTreeMap::new();
        for column in &self.columns {
            let valid = column.id != 0 && !column.name.is_empty() && column.name.len() <= 48
                && column.name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
            if !valid {
                return Err(Fault::new(Code::Export, 0, "projection contains invalid ID or name"));
            }
            let name = column.name.as_str();
            let prior_name = names_by_id.insert(column.id, name);
            let prior_id = ids_by_name.insert(name, column.id);
            if prior_name.is_some_and(|prior| prior != name) || prior_id.is_some_and(|prior| prior != column.id) {
                return Err(Fault::new(Code::Export, 0, "projection assigns conflicting IDs or names"));
            }
        }
        if let Some(filter) = &self.filter {
            if filter.conditions.is_empty() {
                return Err(Fault::new(Code::Export, 0, "filter descriptor has no conditions"));
            }
            limits.check(Allocation::Columns, filter.conditions.len(), 0)?;
            for condition in &filter.conditions {
                if condition.column == 0 {
                    return Err(Fault::new(Code::Export, 0, "filter column ID must be positive"));
                }
            }
        }
        Ok(())
    }

    pub fn ids(&self) -> impl Iterator<Item = u16> + '_ {
        self.columns.iter().map(|column| column.id)
    }

    fn write(&self, writer: &mut impl Write, offset: &mut u64, limits: &Limits) -> Result<()> {
        let first = match self.requested {
            Some(span) => format!("NREX\t1\t{}\t{}\t{}", self.version.byte(), span.start(), span.end()),
            None => format!("NREX\t1\t{}\t*", self.version.byte()),
        };
        emit(writer, &first, offset, limits)?;
        emit(writer, &format!("C\t{}", self.columns.len()), offset, limits)?;
        for column in &self.columns {
            emit(writer, &format!("P\t{}\t{}", column.id, column.name), offset, limits)?;
        }
        if let Some(filter) = &self.filter {
            emit(writer, &format!("F\t{}", filter.descriptor()), offset, limits)?;
        }
        Ok(())
    }

    fn read(reader: &mut Lines<impl BufRead>, limits: &Limits) -> Result<Self> {
        let mut header = take_record(reader)?;
        header.expect("NREX")?;
        header.expect("1")?;
        let (version, version_offset) = header.raw()?;
        let version = Version::from_byte(decimal(version, version_offset)?, version_offset)?;
        let (start, start_offset) = header.raw()?;
        let requested = if start == "*" {
            None
        } else {
            let start = decimal(start, start_offset)?;
            Some(RowSpan::new(start, header.number()?).map_err(|_| {
                Fault::new(Code::Interval, start_offset, "requested span is reversed")
            })?)
        };
        header.end()?;
        let mut dimensions = take_record(reader)?;
        dimensions.expect("C")?;
        let columns_offset = dimensions.position();
        let count = dimensions.number()?;
        dimensions.end()?;
        let mut columns = Vec::new();
        limits.reserve(Allocation::Columns, &mut columns, count, columns_offset)?;
        for _ in 0..count {
            let mut field = take_record(reader)?;
            field.expect("P")?;
            let id = field.number()?;
            let (name, offset) = field.raw()?;
            if name.len() > 48 {
                return Err(Fault::new(Code::Export, offset, "projection name too long"));
            }
            field.end()?;
            columns.push(ProjectedColumn { id, name: name.to_owned() });
        }
        // The optional filter descriptor is a single `F  combine  spec` line.
        // Probe one record; if it starts the event stream instead, requeue it.
        let mut probe = take_record(reader)?;
        let (kind, kind_offset) = probe.raw()?;
        let filter = if kind == "F" {
            let combine_text = probe.raw()?.0;
            let (spec, spec_offset) = probe.raw()?;
            probe.end()?;
            Some(parse_descriptor(combine_text, spec, kind_offset.max(spec_offset))?)
        } else {
            let start = probe.start_offset();
            let line = probe.line().to_owned();
            drop(probe);
            reader.push_back(start, line);
            None
        };
        let manifest = Self { version, requested, columns, filter };
        manifest.validate(limits)?;
        Ok(manifest)
    }
}

pub struct ExchangeWriter<W> {
    writer: W,
    audit: DeliveryAudit,
    position: u64,
    limits: Limits,
    failed: bool,
}

impl<W: Write> ExchangeWriter<W> {
    pub fn new(mut writer: W, manifest: Manifest, limits: Limits) -> Result<Self> {
        let mut position = 0;
        let audit = DeliveryAudit::new(manifest, limits.clone())?;
        audit.manifest().write(&mut writer, &mut position, &limits)?;
        Ok(Self { writer, audit, position, limits, failed: false })
    }

    pub fn manifest(&self) -> &Manifest {
        self.audit.manifest()
    }

    pub fn write_event(&mut self, event: &Event) -> Result<()> {
        self.ensure_active()?;
        let result = self.write_record(event);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn write_record(&mut self, event: &Event) -> Result<()> {
        match event {
            Event::Data(batch) => {
                if self.audit.manifest().ids().ne(batch.columns().iter().copied()) {
                    return Err(Fault::new(
                        Code::Export,
                        self.position,
                        "batch projection differs from manifest",
                    ));
                }
                self.audit.begin_rows(batch.span(), batch.origin(), self.position)?;
                self.emit(&header("B", batch.span(), batch.origin()))?;
                for (number, cells) in batch.rows() {
                    self.audit.row(number, cells, self.position)?;
                    let mut line = format!("D\t{number}");
                    for &cell in cells {
                        write!(&mut line, "\t{}", format_cell(cell)).expect("string writes are infallible");
                        self.limits.check(Allocation::TextLine, line.len().saturating_add(1), self.position)?;
                    }
                    self.emit(&line)?;
                }
                Ok(())
            }
            Event::Filtered(batch) => {
                if self.audit.manifest().ids().ne(batch.columns().iter().copied()) {
                    return Err(Fault::new(
                        Code::Export,
                        self.position,
                        "filtered batch projection differs from manifest",
                    ));
                }
                self.audit.begin_rows(batch.span(), batch.origin(), self.position)?;
                self.emit(&header("B", batch.span(), batch.origin()))?;
                for (number, row) in batch.rows() {
                    match row {
                        Some(cells) => {
                            self.audit.row(number, cells, self.position)?;
                            let mut line = format!("D\t{number}");
                            for &cell in cells {
                                write!(&mut line, "\t{}", format_cell(cell)).expect("string writes are infallible");
                                self.limits.check(Allocation::TextLine, line.len().saturating_add(1), self.position)?;
                            }
                            self.emit(&line)?;
                        }
                        None => {
                            self.audit.excluded_row(number, self.position)?;
                            self.emit(&format!("X\t{number}"))?;
                        }
                    }
                }
                Ok(())
            }
            Event::Gap(gap) => {
                self.audit.gap(gap.span, gap.origin, &gap.fault, self.position)?;
                let mut line = header("G", gap.span, gap.origin);
                write!(&mut line, "\t{}\t{}", gap.fault.code.name(), gap.fault.offset).expect("string write failed");
                self.emit(&line)
            }
        }
    }

    fn emit(&mut self, line: &str) -> Result<()> {
        emit(&mut self.writer, line, &mut self.position, &self.limits)
    }

    fn ensure_active(&self) -> Result<()> {
        if self.failed {
            return Err(Fault::new(Code::State, self.position, "cannot continue partial exchange"));
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<(W, Summary)> {
        self.ensure_active()?;
        let summary = self.audit.summary(self.position)?.clone();
        // Filtered exchanges carry the excluded count in an extended footer;
        // unfiltered exchanges keep the original four-value footer exactly.
        if self.audit.manifest().filter.is_some() {
            self.emit(&format!(
                "E\t{}\t{}\t{}\t{}\t{}",
                summary.events, summary.rows, summary.lost, summary.excluded, summary.digest,
            ))?;
        } else {
            self.emit(&format!(
                "E\t{}\t{}\t{}\t{}",
                summary.events, summary.rows, summary.lost, summary.digest,
            ))?;
        }
        self.writer.flush().map_err(|error| Fault::io(error, self.position))?;
        Ok((self.writer, summary))
    }
}

pub struct ExchangeReader<R> {
    reader: Lines<R>,
    audit: DeliveryAudit,
    limits: Limits,
    complete: bool,
    budget: Budget,
    failed: bool,
}

impl<R: BufRead> ExchangeReader<R> {
    pub fn new(reader: R, limits: Limits) -> Result<Self> {
        let mut reader = Lines::new(reader, &limits);
        let manifest = Manifest::read(&mut reader, &limits)?;
        let audit = DeliveryAudit::new(manifest, limits.clone())?;
        let budget = Budget::new(limits.work);
        Ok(Self { reader, audit, limits, complete: false, failed: false, budget })
    }

    pub fn manifest(&self) -> &Manifest {
        self.audit.manifest()
    }

    pub fn next_event(&mut self) -> Result<Option<Event>> {
        if self.failed {
            return Err(Fault::new(Code::State, self.reader.offset(), "invalid exchange reader state"));
        }
        if self.complete {
            return Ok(None);
        }
        let result = self.consume_event();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn consume_event(&mut self) -> Result<Option<Event>> {
        let mut record = take_record(&mut self.reader)?;
        let (kind, offset) = record.raw()?;
        match kind {
            "B" => {
                let span = read_span(&mut record)?;
                let origin = read_origin(&mut record)?;
                record.end()?;
                self.audit.begin_rows(span, origin, offset)?;
                let ids: Vec<_> = self.audit.manifest().ids().collect();
                let width = ids.len();
                let filtered = self.audit.manifest().filter.is_some();
                let required = self.limits.cell_count(span.count() as usize, width, offset)?;
                let footprint = Footprint::text(required, self.limits.text_line_bytes, offset)?;
                footprint.validate(self.limits.working_bytes, offset)?;
                self.budget.charge(WorkKind::Text, span.count().saturating_add(required as u64), offset)?;
                self.limits.check(Allocation::RowCells, required, offset)?;
                let mut dispositions: Vec<Option<Vec<Cell>>> = Vec::new();
                for expected in span.start()..span.end() {
                    let mut row = take_record(&mut self.reader)?;
                    let row_offset = row.position();
                    let (kind, _) = row.raw()?;
                    let number = row.number()?;
                    if number != expected {
                        return Err(Fault::new(
                            Code::Interval,
                            row_offset,
                            "exchange row is out of sequence",
                        ));
                    }
                    match kind {
                        "D" => {
                            let mut row_cells = Vec::new();
                            for _ in 0..width {
                                row_cells.push(read_cell(&mut row)?);
                            }
                            row.end()?;
                            self.audit.row(number, &row_cells, row_offset)?;
                            dispositions.push(Some(row_cells));
                        }
                        "X" => {
                            row.end()?;
                            self.audit.excluded_row(number, row_offset)?;
                            dispositions.push(None);
                        }
                        _ => {
                            return Err(Fault::new(
                                Code::Export,
                                row_offset,
                                format!("expected D or X row inside batch, found {kind:?}"),
                            ));
                        }
                    }
                }
                if filtered {
                    Ok(Some(Event::Filtered(FilteredBatch::new(span, origin, ids, dispositions)?)))
                } else {
                    let mut cells = Vec::with_capacity(required);
                    for disposition in dispositions {
                        match disposition {
                            Some(row_cells) => cells.extend(row_cells),
                            None => {
                                return Err(Fault::new(
                                    Code::Export,
                                    offset,
                                    "excluded row appears without a filter descriptor",
                                ))
                            }
                        }
                    }
                    Ok(Some(Event::Data(Batch::new(span, origin, ids, cells)?)))
                }
            }
            "G" => {
                let span = read_span(&mut record)?;
                let origin = read_origin(&mut record)?;
                let (code, code_offset) = record.raw()?;
                let code = Code::parse(code)
                    .ok_or_else(|| Fault::new(Code::Export, code_offset, "unknown gap error category"))?;
                let source_offset = record.number()?;
                record.end()?;
                let fault = Fault::new(code, source_offset, "imported source fault");
                self.audit.gap(span, origin, &fault, offset)?;
                Ok(Some(Event::Gap(Gap { span, origin, fault })))
            }
            "E" => {
                let events: u64 = record.number()?;
                let rows: u64 = record.number()?;
                let lost: u64 = record.number()?;
                // New footers are `E events rows lost excluded digest`; the
                // original four-value form `E events rows lost digest` is
                // accepted for exchanges written before row exclusion.
                let fourth: u64 = record.number()?;
                let (excluded, digest) = if record.at_end() {
                    (0u64, fourth)
                } else {
                    (fourth, record.number()?)
                };
                record.end()?;
                let expected = self.audit.summary(offset)?;
                if (events, rows, lost, excluded, digest)
                    != (expected.events, expected.rows, expected.lost, expected.excluded, expected.digest)
                {
                    return Err(Fault::new(
                        Code::Export,
                        offset,
                        "exchange footer disagrees with delivered records",
                    ));
                }
                if let Some(trailing) = self.reader.next_line()? {
                    return Err(Fault::new(
                        Code::Trailing,
                        trailing.offset,
                        "records follow exchange footer",
                    ));
                }
                self.complete = true;
                Ok(None)
            }
            _ => Err(Fault::new(Code::Export, offset, "unknown exchange record type")),
        }
    }

    pub fn finish(mut self) -> Result<Summary> {
        while self.next_event()?.is_some() {}
        Ok(self.audit.summary(self.reader.offset())?.clone())
    }
}

pub(super) fn take_record<R: BufRead>(reader: &mut Lines<R>) -> Result<Record<'_>> {
    let offset = reader.offset();
    let line = reader.next_line()?
        .ok_or_else(|| Fault::new(Code::Truncated, offset, "expected another text record"))?;
    Ok(Record::new(line))
}
