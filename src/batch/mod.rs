//! Batch queries: many receivers, one shared archive read.
//!
//! A [`BatchRequest`] describes one receiver's independent delivery: its own
//! half-open row window and its own ordered column projection (the same column
//! ID may appear several times). Requests may be supplied in any order; every
//! [`BatchDelivery`] and every output writer is aligned with the request list
//! position.
//!
//! The engine opens the archive and index once, scans physical groups in archive
//! order and decodes each touched group once against the union of all requested
//! columns and windows. The shared matrix is then reprojected per request, so
//! overlapping groups never cause repeated physical reads or decodes. Empty
//! windows still produce a complete, footer-sealed exchange with zero events.
//! Recoverable damage in a group is reported once per intersecting request using
//! that request's clipped intersection and the original fault offset.
//!
//! Two entry points are provided:
//!
//! * [`run_batch`] collects every request's [`Event`] stream into a
//!   [`BatchReport`] for in-process consumers and tests.
//! * [`export_batch`] streams one standard verifiable `NREX` exchange into each
//!   caller-supplied writer (one writer per request), the path used by the CLI.

mod report;
mod scan;
mod spec;

pub use report::{write_batch_evidence, write_batch_result};
pub use scan::{BatchConfig, BatchReader, RequestTally};
pub use spec::{parse_inline_request, parse_spec, render_spec, validate_tag, SPEC_KIND, SPEC_VERSION, TAG_MAX_LEN};

use std::io::{Read, Seek, Write};

use crate::delivery::{DeliveryAudit, ExchangeWriter, Manifest, Summary};
use crate::meter::Evidence;
use crate::rows::Event;
use crate::wire::{Code, Fault, Result};

/// One receiver's batch query.
///
/// `columns = None` selects every schema column in schema order. `Some(ids)`
/// uses exactly `ids` as the output slot order; repeated IDs are delivered as
/// equal repeated slots. `range = None` means the whole archive; `Some(span)`
/// is a half-open window that may be empty or fall outside every group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchRequest {
    /// Correlation label / output stem for CLI use. Library callers can rely on
    /// the request position instead.
    pub tag: Option<String>,
    pub range: Option<crate::rows::RowSpan>,
    pub columns: Option<Vec<u16>>,
}

impl BatchRequest {
    /// A request with an explicit ordered projection (repeats preserved).
    pub fn new(range: Option<crate::rows::RowSpan>, columns: Vec<u16>) -> Self {
        Self { tag: None, range, columns: Some(columns) }
    }

    /// A request selecting every schema column in schema order.
    pub fn all_columns(range: Option<crate::rows::RowSpan>) -> Self {
        Self { tag: None, range, columns: None }
    }

    /// Attach a correlation tag (also used as the CLI output file stem).
    pub fn tagged(mut self, tag: impl Into<String>) -> Self {
        self.tag = Some(tag.into());
        self
    }
}

/// One request's collected delivery in request-list order alignment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchDelivery {
    /// Position of this request in the original request list.
    pub index: usize,
    pub tag: Option<String>,
    /// The request's own manifest (window + ordered projected columns).
    pub manifest: Manifest,
    /// Data and gap events in physical group order, clipped to this request.
    pub events: Vec<Event>,
    /// Per-request delivery counters.
    pub tally: RequestTally,
    /// Footer summary/digest computed over `manifest` and `events`; identical
    /// to what an [`ExchangeWriter`] would seal into the exchange text.
    pub summary: Summary,
}

/// Result of [`run_batch`]: one delivery per request in input order plus the
/// shared scan ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchReport {
    pub deliveries: Vec<BatchDelivery>,
    /// Shared physical-read and decode metering: each touched group's bytes and
    /// decode work are booked exactly once for the whole batch.
    pub evidence: Evidence,
}

/// Result of [`export_batch`]: per-request footer summaries and tallies plus
/// the shared ledger. The finished writers are returned so callers can flush or
/// sync their underlying files.
#[derive(Debug)]
pub struct BatchRun<W> {
    pub summaries: Vec<Summary>,
    pub tallies: Vec<RequestTally>,
    pub evidence: Evidence,
    pub writers: Vec<W>,
}

/// Run a batch and collect each request's event stream and sealed summary.
pub fn run_batch<R: Read + Seek>(
    input: R,
    requests: Vec<BatchRequest>,
    config: BatchConfig,
) -> Result<BatchReport> {
    let mut reader = BatchReader::open(input, requests, config.clone())?;
    let request_count = reader.plans().len();
    let mut events: Vec<Vec<Event>> = (0..request_count).map(|_| Vec::new()).collect();
    let (evidence, tallies) = reader.run(|index, event| {
        events[index].push(event);
        Ok(())
    })?;

    let mut deliveries = Vec::with_capacity(request_count);
    for (index, plan) in reader.plans().iter().enumerate() {
        let request = &plan.request;
        let manifest = plan.manifest.clone();
        let mut audit = DeliveryAudit::new(manifest.clone(), config.limits.clone())?;
        for event in &events[index] {
            audit.accept_event(event, 0)?;
        }
        let summary = audit.summary(0)?.clone();
        deliveries.push(BatchDelivery {
            index,
            tag: request.tag.clone(),
            manifest,
            events: std::mem::take(&mut events[index]),
            tally: tallies[index].clone(),
            summary,
        });
    }
    Ok(BatchReport { deliveries, evidence })
}

/// Run a batch and write one complete independent exchange per request into
/// `outputs`, which must contain exactly one writer per request in request
/// order. Each writer receives its own manifest header, physically ordered
/// `B`/`D`/`G` records clipped to that request, and its own sealing `E` footer.
pub fn export_batch<R, W>(
    input: R,
    requests: Vec<BatchRequest>,
    outputs: Vec<W>,
    config: BatchConfig,
) -> Result<BatchRun<W>>
where
    R: Read + Seek,
    W: Write,
{
    if outputs.len() != requests.len() {
        return Err(Fault::new(
            Code::State,
            0,
            format!(
                "batch requires one output writer per request ({} requests, {} writers)",
                requests.len(),
                outputs.len()
            ),
        ));
    }
    let mut reader = BatchReader::open(input, requests, config.clone())?;
    let mut writers: Vec<ExchangeWriter<W>> = outputs
        .into_iter()
        .zip(reader.plans().iter())
        .map(|(output, plan)| {
            ExchangeWriter::new(output, plan.manifest.clone(), config.limits.clone())
        })
        .collect::<Result<_>>()?;

    let (evidence, tallies) = reader.run(|index, event| writers[index].write_event(&event))?;

    let mut summaries = Vec::with_capacity(writers.len());
    let mut finished = Vec::with_capacity(writers.len());
    for writer in writers {
        let (writer, summary) = writer.finish()?;
        summaries.push(summary);
        finished.push(writer);
    }
    Ok(BatchRun { summaries, tallies, evidence, writers: finished })
}

/// Re-export the damage policy so callers can configure a batch without naming
/// the archive module.
pub use crate::archive::Damage as BatchDamage;
