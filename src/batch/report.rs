//! Human-readable batch reports for the `nullraster batch` CLI.

use std::io::Write;
use std::path::Path;

use crate::delivery::Summary;
use crate::meter::Evidence;
use crate::wire::Result;

use super::{BatchRequest, RequestTally};

/// Write the shared scan ledger (the same counters as a single export evidence
/// block) followed by one per-request delivery accounting line.
pub fn write_batch_evidence(
    output: &mut impl Write,
    evidence: &Evidence,
    requests: &[BatchRequest],
    tallies: &[RequestTally],
    summaries: &[Summary],
) -> Result<()> {
    crate::delivery::write_evidence(output, evidence)?;
    writeln!(
        output,
        "batch_request\tindex\ttag\tdata_events\tgap_events\tgroups\trows\tcells\tlost_rows\texchange_events\tdigest"
    )
    .map_err(|error| crate::wire::Fault::io(error, 0))?;
    for (index, ((request, tally), summary)) in requests
        .iter()
        .zip(tallies.iter())
        .zip(summaries.iter())
        .enumerate()
    {
        let tag = request.tag.as_deref().unwrap_or("-");
        writeln!(
            output,
            "batch_request\t{index}\t{tag}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            tally.data_events,
            tally.gap_events,
            tally.groups,
            tally.rows,
            tally.cells,
            tally.lost_rows,
            summary.events,
            summary.digest,
        )
        .map_err(|error| crate::wire::Fault::io(error, 0))?;
    }
    output.flush().map_err(|error| crate::wire::Fault::io(error, 0))?;
    Ok(())
}

/// Write the concise stdout result table mapping each request index/tag to its
/// published exchange path and footer counters.
pub fn write_batch_result(
    output: &mut impl Write,
    requests: &[BatchRequest],
    destinations: &[&Path],
    tallies: &[RequestTally],
    summaries: &[Summary],
    evidence: &Evidence,
) -> Result<()> {
    writeln!(
        output,
        "batch\trequests\tgroups_decoded\tgroups_skipped\tphysical_bytes\twork"
    )
    .map_err(|error| crate::wire::Fault::io(error, 0))?;
    writeln!(
        output,
        "batch_total\t{}\t{}\t{}\t{}\t{}",
        requests.len(),
        evidence.metrics.groups_decoded,
        evidence.metrics.groups_skipped,
        evidence.metrics.physical_bytes,
        evidence.metrics.work,
    )
    .map_err(|error| crate::wire::Fault::io(error, 0))?;
    writeln!(output, "request\tindex\ttag\tevents\trows\tlost\tdigest\toutput")
        .map_err(|error| crate::wire::Fault::io(error, 0))?;
    for (index, (((request, _tally), summary), destination)) in requests
        .iter()
        .zip(tallies.iter())
        .zip(summaries.iter())
        .zip(destinations.iter().copied())
        .enumerate()
    {
        let tag = request.tag.as_deref().unwrap_or("-");
        writeln!(
            output,
            "request\t{index}\t{tag}\t{}\t{}\t{}\t{}\t{}",
            summary.events,
            summary.rows,
            summary.lost,
            summary.digest,
            destination.display(),
        )
        .map_err(|error| crate::wire::Fault::io(error, 0))?;
    }
    output.flush().map_err(|error| crate::wire::Fault::io(error, 0))?;
    Ok(())
}
