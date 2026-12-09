//! Shared archive scan for a batch of independent requests.
//!
//! The scanner opens the archive and its index once, walks physical groups in
//! archive order, reads each touched group's frame bytes once and decodes it
//! once against the union of every intersecting request's columns and the
//! bounding window of their intersections. The resulting shared matrix is then
//! reprojected into each request's own window and ordered column slots, so
//! repeated column selections and shuffled request lists are handled by index
//! alignment rather than by repeated reads or decodes.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek};

use crate::archive::{self, Damage, Index, IndexMode, Options, ReaderCore};
use crate::delivery::Manifest;
use crate::meter::{Allocation, Counter, Coverage, Evidence, Limits};
use crate::rows::{Batch, Event, GroupStamp, Projection, Query, RowSpan, Schema};
use crate::wire::{Code, Fault, FrameKind, Result, MAGIC};

use super::BatchRequest;

/// Per-request compiled plan: its own projection order plus the mapping from
/// column id to the slot it occupies in the shared union matrix.
pub(crate) struct RequestPlan {
    pub request: BatchRequest,
    pub projection: Projection,
    pub manifest: Manifest,
    pub union_slot: BTreeMap<u16, usize>,
}

/// Delivery counters accumulated while fanning one shared scan out. These count
/// per-request delivery work only; the shared [`Evidence`] ledger counts the
/// single physical reads and decodes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestTally {
    pub data_events: u64,
    pub gap_events: u64,
    pub groups: u64,
    pub rows: u64,
    pub cells: u64,
    pub lost_rows: u64,
}

impl RequestTally {
    pub(crate) fn observe(&mut self, event: &Event) {
        match event {
            Event::Data(batch) => {
                self.data_events += 1;
                self.groups += 1;
                self.rows += batch.span().count();
                self.cells = self.cells.saturating_add(
                    batch.span().count().saturating_mul(batch.width() as u64),
                );
            }
            Event::Gap(gap) => {
                self.gap_events += 1;
                self.lost_rows = self.lost_rows.saturating_add(gap.span.count());
            }
        }
    }
}

/// Configuration for a batch scan.
#[derive(Clone, Debug)]
pub struct BatchConfig {
    pub limits: Limits,
    pub damage: Damage,
    pub index: IndexMode,
}

impl Default for BatchConfig {
    /// Batch delivery is a fan-out contract: a recoverable bad group is
    /// reported per intersecting request instead of aborting all receivers.
    /// Index access defaults to the same recover mode as single exports.
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            damage: Damage::Report,
            index: IndexMode::Recover,
        }
    }
}

/// One shared-read batch engine. Construct with [`BatchReader::open`] and drive
/// the physical-order scan with [`BatchReader::run`].
pub struct BatchReader<R> {
    input: R,
    core: ReaderCore,
    index: Index,
    schema: Schema,
    plans: Vec<RequestPlan>,
    union: Projection,
    config: BatchConfig,
}

impl<R: Read + Seek> BatchReader<R> {
    /// Open the archive, validate the schema and load/rebuild the index exactly
    /// once, then compile every request projection against the schema.
    pub fn open(mut input: R, requests: Vec<BatchRequest>, config: BatchConfig) -> Result<Self> {
        if requests.is_empty() {
            return Err(Fault::new(Code::Export, 0, "batch requires at least one request"));
        }
        let end = input.seek(std::io::SeekFrom::End(0))
            .map_err(|error| Fault::io(error, 0))?;
        let mut core = ReaderCore::new(
            Options {
                limits: config.limits.clone(),
                query: Query::default(),
                damage: config.damage,
            },
            Coverage::Index,
        );

        let mut magic = [0; MAGIC.len()];
        archive::read_at(&mut input, &mut core, 0, &mut magic)?;
        if let Some(bad) = magic.iter().zip(MAGIC).position(|(actual, expected)| *actual != expected) {
            return Err(Fault::new(
                Code::Magic,
                bad as u64,
                "archive magic mismatch",
            ));
        }
        let begin = MAGIC.len() as u64;
        let schema_header = archive::header_at(&mut input, &mut core, begin, end)?;
        let schema_frame = archive::frame_at(&mut input, &mut core, schema_header)?;
        core.schema(&schema_frame)?;
        let schema = core.schema.clone().expect("schema validated by core");
        let first_group = schema_header.end;
        drop(schema_frame);

        let index = match config.index {
            IndexMode::Rebuild => {
                core.evidence.coverage = Coverage::Rebuilt;
                archive::rebuild(&mut input, &mut core, first_group, end)?
            }
            IndexMode::Required | IndexMode::Recover => {
                let footer = archive::footer_at(&mut input, &mut core, first_group, end);
                let loaded = footer
                    .and_then(|footer| archive::load_index(&mut input, &mut core, footer, first_group, end));
                match loaded {
                    Ok(index) => index,
                    Err(fault)
                        if config.index == IndexMode::Recover
                            && !matches!(fault.code, Code::Io | Code::Limit) =>
                    {
                        core.evidence.coverage = Coverage::Rebuilt;
                        core.evidence.index_fault = Some(fault);
                        archive::rebuild(&mut input, &mut core, first_group, end)?
                    }
                    Err(fault) => return Err(fault),
                }
            }
        };

        let mut plans = Vec::with_capacity(requests.len());
        let mut union_ids = Vec::new();
        let mut seen_union = BTreeSet::new();
        for request in requests {
            let query = Query { range: request.range, columns: request.columns.clone() };
            let projection = query.compile(&schema, &config.limits)?;
            let manifest = Manifest::from_schema(
                &schema,
                projection.ids(),
                request.range,
                &config.limits,
            )?;
            for &id in projection.ids() {
                if seen_union.insert(id) {
                    union_ids.push(id);
                }
            }
            plans.push(RequestPlan {
                request,
                projection,
                manifest,
                union_slot: BTreeMap::new(),
            });
        }
        let union = Projection::new(union_ids.clone(), &schema, &config.limits)?;
        let union_slot: BTreeMap<u16, usize> =
            union_ids.into_iter().enumerate().map(|(slot, id)| (id, slot)).collect();
        for plan in &mut plans {
            plan.union_slot = union_slot.clone();
        }

        Ok(Self { input, core, index, schema, plans, union, config })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub(crate) fn plans(&self) -> &[RequestPlan] {
        &self.plans
    }

    /// Shared physical/decode ledger. Every counter here refers to work done
    /// once for the whole batch; per-request delivery accounting is in the
    /// returned [`RequestTally`] values.
    pub fn evidence(&self) -> &Evidence {
        &self.core.evidence
    }

    /// Scan all indexed groups in physical order. `emit` receives
    /// `(request_index, event)` for every fan-out record; request indices are
    /// positions in the original request list, so shuffled input order is
    /// preserved by alignment.
    pub fn run<F>(&mut self, mut emit: F) -> Result<(Evidence, Vec<RequestTally>)>
    where
        F: FnMut(usize, Event) -> Result<()>,
    {
        let request_count = self.plans.len();
        let mut tallies = vec![RequestTally::default(); request_count];

        for entry in self.index.entries() {
            // Every request whose window intersects this physical group, with
            // its own clipped intersection span.
            let mut touches: Vec<(usize, RowSpan)> = Vec::new();
            for (index, plan) in self.plans.iter().enumerate() {
                let request_window = plan.request.range.unwrap_or(entry.rows);
                if let Some(intersection) = entry.rows.intersection(request_window) {
                    touches.push((index, intersection));
                }
            }
            if touches.is_empty() {
                self.core.evidence.metrics.add(Counter::GroupsSkipped, 1);
                continue;
            }

            // Contiguous bounding window covering all per-request intersections
            // inside this group; it stays within the group's row span.
            let shared_start = touches.iter().map(|(_, span)| span.start()).min().expect("touches non-empty");
            let shared_end = touches.iter().map(|(_, span)| span.end()).max().expect("touches non-empty");
            let shared_window = RowSpan::new(shared_start, shared_end)?;

            // One physical header read, one payload read, one prefix decode.
            let header = archive::header_at(
                &mut self.input,
                &mut self.core,
                entry.origin.offset,
                entry.origin.end,
            )?;
            if header.kind != FrameKind::Group || archive::frame_origin(header) != entry.origin {
                return Err(Fault::new(
                    Code::Index,
                    entry.origin.offset,
                    "indexed group headers changed",
                ));
            }
            let frame = archive::frame_at(&mut self.input, &mut self.core, header)?;
            let stamp = GroupStamp::decode(&frame.payload, header.payload_offset)?;
            if stamp.span != entry.rows {
                return Err(Fault::new(
                    Code::Index,
                    header.payload_offset,
                    "indexed row interval changed",
                ));
            }

            // The single shared decode of this group.
            match self.core.decode_shared(&frame, stamp, &self.union, shared_window) {
                Ok(shared) => {
                    for (index, intersection) in &touches {
                        let plan = &self.plans[*index];
                        let batch = project_batch(&shared, *intersection, plan, &self.config.limits)?;
                        let event = Event::Data(batch);
                        tallies[*index].observe(&event);
                        emit(*index, event)?;
                    }
                }
                Err(fault) => {
                    // Limit failures and stop mode are terminal, matching the
                    // single-reader contract. Recoverable payload damage is
                    // fanned out as one gap per intersecting request, each with
                    // that request's own clipped interval and the unchanged
                    // original fault category/offset/source origin.
                    if fault.code == Code::Limit || self.config.damage == Damage::Stop {
                        return Err(fault);
                    }
                    self.core.evidence.metrics.add(Counter::GapRows, shared_window.count());
                    let origin = archive::frame_origin(header);
                    for (index, intersection) in &touches {
                        let gap = crate::rows::Gap {
                            span: *intersection,
                            origin,
                            fault: fault.clone(),
                        };
                        let event = Event::Gap(gap);
                        tallies[*index].observe(&event);
                        emit(*index, event)?;
                    }
                }
            }
        }

        Ok((self.core.evidence.clone(), tallies))
    }
}

/// Extract one request-shaped batch from the shared union matrix. The shared
/// matrix covers `shared.span()` with one slot per union column in union order;
/// this copy applies the request window and the request's ordered slots
/// (including repeated ids).
fn project_batch(
    shared: &Batch,
    window: RowSpan,
    plan: &RequestPlan,
    limits: &Limits,
) -> Result<Batch> {
    let shared_start = shared.span().start();
    let shared_width = shared.width();
    let ids = plan.projection.ids();
    let row_count = window.count() as usize;
    let cell_count = limits.cell_count(row_count, ids.len(), window.start())?;
    let mut cells = Vec::new();
    limits.reserve(Allocation::RowCells, &mut cells, cell_count, window.start())?;
    for row in window.start()..window.end() {
        let row_base = usize::try_from(row - shared_start)
            .map_err(|_| Fault::new(Code::Interval, window.start(), "row outside shared batch"))?
            .checked_mul(shared_width)
            .ok_or_else(|| Fault::new(Code::Limit, window.start(), "shared row offset overflow"))?;
        for id in ids {
            let slot = plan
                .union_slot
                .get(id)
                .copied()
                .expect("every request column is in the union projection");
            cells.push(shared.cells()[row_base + slot]);
        }
    }
    Batch::new(window, shared.origin(), ids.to_vec(), cells)
}
