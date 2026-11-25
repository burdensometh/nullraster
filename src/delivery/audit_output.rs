use std::io::Write;

use crate::archive::{AuditSummary, GroupOutcome, GroupReceipt};
use crate::wire::{Fault, Result};

pub struct AuditOutput<W> {
    output: W,
    published: bool,
}

impl<W: Write> AuditOutput<W> {
    pub fn new(output: W) -> Self {
        Self {
            output,
            published: false,
        }
    }

    fn start(&mut self) -> Result<()> {
        if !self.published {
            writeln!(
                self.output,
                "row_start\trow_end\tbyte_start\tbyte_end\tchecksum\tstate\tfault\tfault_offset"
            ).map_err(|error| Fault::io(error, 0))?;
            self.published = true;
        }
        Ok(())
    }

    pub fn receive(&mut self, receipt: GroupReceipt) -> Result<()> {
        self.start()?;
        write!(
            self.output,
            "{}\t{}\t{}\t{}\t{}\t",
            receipt.rows.start(),
            receipt.rows.end(),
            receipt.origin.offset,
            receipt.origin.end,
            receipt.origin.checksum,
        ).map_err(|error| Fault::io(error, receipt.origin.offset))?;
        match receipt.result {
            GroupOutcome::Verified => {
                writeln!(self.output, "verified\t-\t-")
                    .map_err(|error| Fault::io(error, receipt.origin.offset))
            }
            GroupOutcome::Damaged(fault) => {
                writeln!(self.output, "damaged\t{}\t{}", fault.code.name(), fault.offset)
                    .map_err(|error| Fault::io(error, receipt.origin.offset))
            }
        }
    }

    pub fn finish(mut self, summary: &AuditSummary) -> Result<W> {
        self.start()?;
        writeln!(
            self.output,
            "total\t{}\t{}\t{}\t{}",
            summary.accepted_groups,
            summary.damaged_groups,
            summary.accepted_rows,
            summary.damaged_rows,
        ).map_err(|error| Fault::io(error, 0))?;
        self.output.flush().map_err(|error| Fault::io(error, 0))?;
        Ok(self.output)
    }
}
