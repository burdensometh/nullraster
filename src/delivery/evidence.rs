use std::io::Write;

use crate::archive::{Entry, Index};
use crate::meter::Evidence;
use crate::rows::{RowSpan, Schema};
use crate::wire::{Fault, Result};

use super::Summary;

pub fn write_summary(output: &mut impl Write, report: &Summary) -> Result<()> {
    line(output, format_args!("events\t{}", report.events))?;
    line(output, format_args!("rows\t{}", report.rows))?;
    line(output, format_args!("lost\t{}", report.lost))?;
    line(output, format_args!("digest\t{}", report.digest))?;
    line(output, format_args!("slot\tabsent\tnull\tvalues\tmin\tmax"))?;
    for (index, column) in report.columns.iter().enumerate() {
        let minimum = display_value(column.minimum, report.fixed_point);
        let maximum = display_value(column.maximum, report.fixed_point);
        line(output, format_args!(
            "{index}\t{}\t{}\t{}\t{minimum}\t{maximum}",
            column.absent, column.null, column.values,
        ))?;
    }
    output.flush().map_err(|error| Fault::io(error, 0))
}

pub fn write_evidence(output: &mut impl Write, evidence: &Evidence) -> Result<()> {
    line(output, format_args!("coverage\t{}", evidence.coverage.name()))?;
    if let Some(requested) = evidence.requested {
        line(output, format_args!("request\t{}\t{}", requested.start(), requested.end()))?;
    }
    if let Some(fault) = &evidence.index_fault {
        line(output, format_args!("index_fault\t{}\t{}", fault.code.name(), fault.offset))?;
    }
    let metrics = &evidence.metrics;
    for (name, value) in [
        ("physical_bytes", metrics.physical_bytes),
        ("payload_bytes", metrics.payload_bytes),
        ("groups_decoded", metrics.groups_decoded),
        ("groups_skipped", metrics.groups_skipped),
        ("raw_cells", metrics.raw_cells),
        ("delivered_rows", metrics.delivered_rows),
        ("delivered_cells", metrics.delivered_cells),
        ("gap_rows", metrics.gap_rows),
        ("peak_frame_bytes", metrics.peak_frame_bytes as u64),
        ("peak_cells", metrics.peak_cells as u64),
        ("work", metrics.work),
        ("peak_working_bytes", metrics.peak_working_bytes as u64),
    ] {
        line(output, format_args!("{name}\t{value}"))?;
    }
    for (name, value) in metrics.operations.counters() {
        line(output, format_args!("{name}\t{value}"))?;
    }
    output.flush().map_err(|error| Fault::io(error, 0))
}

pub fn write_inventory(
    output: &mut impl Write,
    schema: &Schema,
    index: &Index,
    window: Option<RowSpan>,
) -> Result<()> {
    line(output, format_args!("version\t{}", schema.version.byte()))?;
    for column in schema.columns() {
        line(output, format_args!("column\t{}\t{}", column.id, column.name))?;
    }
    line(output, format_args!("group\trow_start\trow_end\tbyte_start\tbyte_end\tchecksum"))?;
    for slot in index.between(window) {
        write_entry(output, slot, &index.entries()[slot])?;
    }
    output.flush().map_err(|error| Fault::io(error, 0))
}

fn write_entry(output: &mut impl Write, number: usize, entry: &Entry) -> Result<()> {
    line(output, format_args!(
        "{number}\t{}\t{}\t{}\t{}\t{}",
        entry.rows.start(),
        entry.rows.end(),
        entry.origin.offset,
        entry.origin.end,
        entry.origin.checksum,
    ))
}

fn display_value(value: Option<i64>, fixed_point: bool) -> String {
    value
        .map(|number| {
            if fixed_point {
                super::text::format_fixed(number)
            } else {
                number.to_string()
            }
        })
        .unwrap_or_else(|| "-".to_owned())
}

fn line(output: &mut impl Write, contents: std::fmt::Arguments<'_>) -> Result<()> {
    output.write_fmt(contents).map_err(|error| Fault::io(error, 0))?;
    output.write_all(b"\n").map_err(|error| Fault::io(error, 0))
}
