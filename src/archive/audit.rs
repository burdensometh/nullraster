use std::io::{Read, Seek};

use crate::meter::{Evidence, Limits};
use crate::rows::{Event, Origin, RowSpan, Schema};
use crate::wire::{Code, Fault, Result};

use super::{Damage, IndexMode, Options, SeekReader, StreamReader};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupOutcome {
    Verified,
    Damaged(Fault),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupReceipt {
    pub rows: RowSpan,
    pub origin: Origin,
    pub result: GroupOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditSummary {
    pub accepted_groups: u64,
    pub damaged_groups: u64,
    pub accepted_rows: u64,
    pub damaged_rows: u64,
    pub first_fault: Option<Fault>,
    pub last_row: Option<u64>,
    pub source: Evidence,
}

struct Audit {
    accepted_groups: u64,
    damaged_groups: u64,
    accepted_rows: u64,
    damaged_rows: u64,
    first_fault: Option<Fault>,
    last_row: Option<u64>,
}

impl Audit {
    fn new() -> Self {
        Self {
            accepted_groups: 0,
            damaged_groups: 0,
            accepted_rows: 0,
            damaged_rows: 0,
            first_fault: None,
            last_row: None,
        }
    }

    fn capture(&mut self, event: Event) -> GroupReceipt {
        let rows = event.span();
        let origin = event.origin();
        let result = match event {
            Event::Data(_) => {
                self.accepted_groups += 1;
                self.accepted_rows += rows.count();
                GroupOutcome::Verified
            }
            Event::Filtered(batch) => {
                self.accepted_groups += 1;
                self.accepted_rows += batch.delivered_count();
                GroupOutcome::Verified
            }
            Event::Gap(gap) => {
                self.damaged_groups += 1;
                self.damaged_rows += rows.count();
                if self.first_fault.is_none() {
                    self.first_fault = Some(gap.fault.clone());
                }
                GroupOutcome::Damaged(gap.fault)
            }
        };
        self.last_row = Some(rows.end() - 1);
        GroupReceipt {
            rows,
            origin,
            result,
        }
    }

    fn finish(self, source: Evidence) -> AuditSummary {
        AuditSummary {
            accepted_groups: self.accepted_groups,
            damaged_groups: self.damaged_groups,
            accepted_rows: self.accepted_rows,
            damaged_rows: self.damaged_rows,
            first_fault: self.first_fault,
            last_row: self.last_row,
            source,
        }
    }
}

pub struct AuditScope {
    pub limits: Limits,
    pub range: Option<RowSpan>,
}

impl AuditScope {
    fn options(self) -> Options {
        Options {
            limits: self.limits,
            query: crate::rows::Query {
                range: self.range,
                columns: Some(Vec::new()),
                filter: None,
            },
            damage: Damage::Report,
        }
    }
}

pub fn audit_seek(
    input: impl Read + Seek,
    scope: AuditScope,
    mode: IndexMode,
    mut inspect: impl FnMut(&Schema, GroupReceipt) -> Result<()>,
) -> Result<AuditSummary> {
    let mut archive = SeekReader::open(input, scope.options(), mode)?;
    let mut audit = Audit::new();
    while let Some(event) = archive.next_event()? {
        inspect(archive.schema(), audit.capture(event))?;
    }
    Ok(audit.finish(archive.evidence().clone()))
}

pub fn audit_stream(
    mut input: impl Read,
    scope: AuditScope,
    mut inspect: impl FnMut(&Schema, GroupReceipt) -> Result<()>,
) -> Result<AuditSummary> {
    let mut buffer = [0; 4096];
    let mut archive = StreamReader::new(scope.options());
    let mut audit = Audit::new();
    loop {
        match input.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => archive.push_records(&buffer[..read], |schema, event| {
                inspect(schema, audit.capture(event))
            })?,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(Fault::io(error, archive.position())),
        }
    }
    archive.finish()?;
    Ok(audit.finish(archive.evidence().clone()))
}

impl AuditSummary {
    pub fn ensure_clean(&self) -> Result<()> {
        if let Some(fault) = &self.first_fault {
            return Err(fault.clone());
        }
        if self.accepted_rows != self.source.metrics.delivered_rows
            || self.damaged_rows != self.source.metrics.gap_rows
        {
            return Err(Fault::new(
                Code::State,
                0,
                "audit row counters disagree with reader evidence",
            ));
        }
        Ok(())
    }
}
