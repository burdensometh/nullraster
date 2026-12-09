//! Merge several NullRaster archive shards into one canonical archive.
//!
//! Shards share the same column IDs and the same ID→name mapping but may
//! declare their columns in a different order. Every source group is fully
//! decoded to the three-state cell model (absent / explicit null / signed
//! value, with multipliers already applied) and re-encoded in the first
//! shard's schema order, so nulls and unspecified cells survive unchanged.
//!
//! Groups from all shards are sorted by absolute row start. Cross-shard row
//! overlaps, schema disagreements and damaged groups are collected with
//! their concrete sources and byte positions; when any problem exists the
//! function returns [`MergeError::Rejected`] before writing a single byte to
//! the destination. The CLI additionally stages the output in a temporary
//! file and only hard-links it into place on success, so a failed merge can
//! never leave a target that looks complete.
//!
//! On success the output is a normal indexed NullRaster archive plus a
//! kind-4 provenance frame carrying the full lineage catalog.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::path::Path;

use crate::meter::{Allocation, Limits};
use crate::rows::{Cell, Column, Event, Origin, Query, RowSpan, Schema};
use crate::wire::{Code, Fault, Result as WireResult, Version};

use super::provenance::{self, ProvenanceCatalog, ProvenanceRecord, SourceInfo};
use super::{ArchiveWriter, Damage, IndexMode, Options, SeekReader};

/// One named shard input. `reader` is typically a [`File`] or an in-memory
/// `std::io::Cursor<Vec<u8>>` in tests.
pub struct MergeSource<R> {
    /// Source identity rendered in reports and the provenance catalog.
    pub name: String,
    pub reader: R,
}

impl<R> MergeSource<R> {
    pub fn new(name: impl Into<String>, reader: R) -> Self {
        Self {
            name: name.into(),
            reader,
        }
    }
}

/// Controls a merge.
#[derive(Clone, Debug)]
pub struct MergeOptions {
    pub limits: Limits,
    /// Index strategy used when opening each shard. The default `Recover`
    /// rebuilds a broken-but-readable index; damaged groups still abort.
    pub index_mode: IndexMode,
    /// Write the standard index frame and footer in the merged archive.
    /// The provenance frame is always written.
    pub indexed: bool,
}

impl Default for MergeOptions {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            index_mode: IndexMode::Recover,
            indexed: true,
        }
    }
}

/// Stable identity of a merge input in reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceRef {
    pub ordinal: usize,
    pub name: String,
}

/// A row range together with its physical frame location in one source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeRef {
    pub source: SourceRef,
    pub rows: RowSpan,
    pub origin: Origin,
}

/// A concrete problem that prevents a merge from being published.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeIssue {
    /// The shard schema does not match the first shard's ID→name mapping.
    Schema { source: SourceRef, detail: String },
    /// Two decoded group ranges cover overlapping absolute rows.
    Overlap { first: RangeRef, second: RangeRef },
    /// A shard could not be read or one of its groups is damaged.
    ShardFault { source: SourceRef, fault: Fault },
}

impl MergeIssue {
    /// One-line, source-anchored rendering used by CLI error output.
    pub fn render(&self) -> String {
        match self {
            Self::Schema { source, detail } => {
                format!(
                    "schema mismatch in {} (#{}): {detail}",
                    source.name, source.ordinal
                )
            }
            Self::Overlap { first, second } => {
                format!(
                    "row overlap: {} (#{}) rows {}:{} bytes {}..{} (crc {:08x}) \
                     overlaps {} (#{}) rows {}:{} bytes {}..{} (crc {:08x})",
                    first.source.name,
                    first.source.ordinal,
                    first.rows.start(),
                    first.rows.end(),
                    first.origin.offset,
                    first.origin.end,
                    first.origin.checksum,
                    second.source.name,
                    second.source.ordinal,
                    second.rows.start(),
                    second.rows.end(),
                    second.origin.offset,
                    second.origin.end,
                    second.origin.checksum,
                )
            }
            Self::ShardFault { source, fault } => {
                format!(
                    "bad shard {} (#{}): {}@{} {}",
                    source.name,
                    source.ordinal,
                    fault.code.name(),
                    fault.offset,
                    fault.detail
                )
            }
        }
    }
}

/// Result of a merge attempt. [`MergeError::Rejected`] means the plan was
/// invalid and the destination received no archive bytes; [`MergeError::Failed`]
/// is an I/O, resource or encoding failure while writing.
#[derive(Debug)]
pub enum MergeError {
    Rejected(Vec<MergeIssue>),
    Failed(Fault),
}

impl MergeError {
    pub fn issues(&self) -> &[MergeIssue] {
        match self {
            Self::Rejected(issues) => issues,
            Self::Failed(_) => &[],
        }
    }

    /// Flatten the structured rejection into the crate's plain [`Fault`]
    /// style for the CLI error channel, preserving every source-anchored
    /// issue in the detail text.
    pub fn into_fault(self) -> Fault {
        match self {
            Self::Failed(fault) => fault,
            Self::Rejected(issues) => {
                let detail = format!(
                    "merge rejected with {} problem(s):\n  - {}",
                    issues.len(),
                    issues
                        .iter()
                        .map(MergeIssue::render)
                        .collect::<Vec<_>>()
                        .join("\n  - ")
                );
                Fault::new(Code::Interval, 0, detail)
            }
        }
    }
}

impl std::fmt::Display for MergeError {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected(issues) => {
                write!(
                    output,
                    "merge rejected with {} problem(s):\n  - {}",
                    issues.len(),
                    issues
                        .iter()
                        .map(MergeIssue::render)
                        .collect::<Vec<_>>()
                        .join("\n  - ")
                )
            }
            Self::Failed(fault) => write!(output, "{fault}"),
        }
    }
}

impl std::error::Error for MergeError {}

impl From<Fault> for MergeError {
    fn from(fault: Fault) -> Self {
        Self::Failed(fault)
    }
}

/// Successful merge outcome; the catalog is also embedded in the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeReport {
    pub catalog: ProvenanceCatalog,
    pub groups: usize,
    pub rows: u64,
}

/// Merge named files from disk. This is the CLI-facing entry point; the
/// generic [`merge_shards`] entry accepts seekable readers (for tests and
/// library use).
pub fn merge_files<P: AsRef<Path>, W: Write>(
    paths: &[P],
    output: W,
    options: MergeOptions,
) -> Result<MergeReport, MergeError> {
    let mut sources = Vec::with_capacity(paths.len());
    for path in paths {
        let path = path.as_ref();
        let file = File::open(path).map_err(|error| MergeError::Failed(Fault::io(error, 0)))?;
        sources.push(MergeSource::new(path.display().to_string(), file));
    }
    merge_shards(sources, output, options)
}

struct ScannedGroup {
    rows: RowSpan,
    origin: Origin,
    column_ids: Vec<u16>,
    /// Cells in the source schema's column order, row-major.
    cells: Vec<Cell>,
}

struct SourceScan {
    info: SourceInfo,
    groups: Vec<ScannedGroup>,
}

struct PlannedGroup {
    source_ordinal: u16,
    source_name: String,
    rows: RowSpan,
    origin: Origin,
    /// Cells in canonical (first-source) schema order; `None` when the
    /// source schema is incompatible (such a merge is rejected).
    canonical_cells: Option<Vec<Cell>>,
}

/// Merge all `sources` into `output`.
///
/// The validation/planning pass reads every shard completely and writes
/// nothing to `output`; only after the plan is clean is the merged archive
/// encoded. The output writer is therefore left untouched on rejection.
pub fn merge_shards<R, W>(
    sources: Vec<MergeSource<R>>,
    output: W,
    options: MergeOptions,
) -> Result<MergeReport, MergeError>
where
    R: Read + Seek,
    W: Write,
{
    if sources.is_empty() {
        return Err(MergeError::Failed(Fault::new(
            Code::State,
            0,
            "merge requires at least one shard",
        )));
    }

    let mut issues: Vec<MergeIssue> = Vec::new();
    let mut scans: Vec<SourceScan> = Vec::with_capacity(sources.len());

    for (ordinal, source) in sources.into_iter().enumerate() {
        let ordinal16 = u16::try_from(ordinal).map_err(|_| {
            MergeError::Failed(Fault::new(Code::Limit, 0, "too many merge sources"))
        })?;
        let source_ref = SourceRef {
            ordinal,
            name: source.name.clone(),
        };
        match scan_source(source, ordinal16, &options) {
            Ok(scan) => scans.push(scan),
            Err(fault) => issues.push(MergeIssue::ShardFault {
                source: source_ref,
                fault,
            }),
        }
    }

    // The canonical schema is the first successfully scanned shard in
    // argument order. On a clean run that is input #0.
    let canonical_index = scans
        .iter()
        .enumerate()
        .min_by_key(|(_, scan)| scan.info.ordinal)
        .map(|(index, _)| index);
    let Some(canonical_index) = canonical_index else {
        return Err(MergeError::Rejected(issues));
    };
    let canonical = &scans[canonical_index];
    let canonical_columns = &canonical.info.columns;
    let canonical_ids: Vec<u16> = canonical_columns.iter().map(|column| column.id).collect();
    let canonical_map: BTreeMap<u16, &Column> = canonical_columns
        .iter()
        .map(|column| (column.id, column))
        .collect();

    // Schema reconciliation: identical IDs and identical ID→name mapping;
    // order is deliberately not compared.
    let mut compatible = vec![true; scans.len()];
    for (index, scan) in scans.iter().enumerate() {
        if index == canonical_index {
            continue;
        }
        let source_ref = SourceRef {
            ordinal: scan.info.ordinal as usize,
            name: scan.info.name.clone(),
        };
        let shard_map: BTreeMap<u16, &Column> = scan
            .info
            .columns
            .iter()
            .map(|column| (column.id, column))
            .collect();
        for canonical_column in canonical_columns {
            match shard_map.get(&canonical_column.id) {
                None => {
                    compatible[index] = false;
                    issues.push(MergeIssue::Schema {
                        source: source_ref.clone(),
                        detail: format!(
                            "column {} named {:?} is declared by the first shard but missing here",
                            canonical_column.id, canonical_column.name
                        ),
                    });
                }
                Some(actual) if actual.name != canonical_column.name => {
                    compatible[index] = false;
                    issues.push(MergeIssue::Schema {
                        source: source_ref.clone(),
                        detail: format!(
                            "column {} is named {:?} here but {:?} in the first shard",
                            canonical_column.id, actual.name, canonical_column.name
                        ),
                    });
                }
                Some(_) => {}
            }
        }
        for column in &scan.info.columns {
            if !canonical_map.contains_key(&column.id) {
                compatible[index] = false;
                issues.push(MergeIssue::Schema {
                    source: source_ref.clone(),
                    detail: format!(
                        "column {} named {:?} is absent from the first shard schema",
                        column.id, column.name
                    ),
                });
            }
        }
    }

    // Build the sorted merge plan and reorder cells into canonical order.
    let canonical_width = canonical_columns.len();
    let mut planned: Vec<PlannedGroup> = Vec::new();
    let mut total_cells = 0usize;
    for (index, scan) in scans.iter().enumerate() {
        let shard_positions: BTreeMap<u16, usize> = scan
            .info
            .columns
            .iter()
            .enumerate()
            .map(|(position, column)| (column.id, position))
            .collect();
        for group in &scan.groups {
            let canonical_cells = if compatible[index] {
                let count = usize::try_from(group.rows.count()).map_err(|_| {
                    MergeError::Failed(Fault::new(
                        Code::Limit,
                        group.origin.offset,
                        "row count overflows",
                    ))
                })?;
                let shard_width = group.column_ids.len();
                let mut reordered = vec![Cell::Absent; count * canonical_width];
                for (canonical_slot, &id) in canonical_ids.iter().enumerate() {
                    let shard_slot = shard_positions[&id];
                    for row in 0..count {
                        reordered[row * canonical_width + canonical_slot] =
                            group.cells[row * shard_width + shard_slot];
                    }
                }
                total_cells = total_cells.saturating_add(reordered.len());
                Some(reordered)
            } else {
                None
            };
            planned.push(PlannedGroup {
                source_ordinal: scan.info.ordinal,
                source_name: scan.info.name.clone(),
                rows: group.rows,
                origin: group.origin,
                canonical_cells,
            });
        }
    }
    options
        .limits
        .check(Allocation::RowCells, total_cells, 0)
        .map_err(MergeError::from)?;

    // Absolute-row ordering. Equal starts would already be an overlap.
    planned.sort_by(|a, b| {
        a.rows
            .start()
            .cmp(&b.rows.start())
            .then(a.source_ordinal.cmp(&b.source_ordinal))
            .then(a.origin.offset.cmp(&b.origin.offset))
    });

    // Sweep for cross-source (and any) half-open row-range overlaps using a
    // min-end heap of still-active earlier intervals.
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;
    let mut active: BinaryHeap<Reverse<(u64, usize)>> = BinaryHeap::new();
    for (index, group) in planned.iter().enumerate() {
        while let Some(Reverse((end, _))) = active.peek() {
            if *end <= group.rows.start() {
                active.pop();
            } else {
                break;
            }
        }
        for Reverse((_, earlier)) in &active {
            let first = &planned[*earlier];
            issues.push(MergeIssue::Overlap {
                first: RangeRef {
                    source: SourceRef {
                        ordinal: first.source_ordinal as usize,
                        name: first.source_name.clone(),
                    },
                    rows: first.rows,
                    origin: first.origin,
                },
                second: RangeRef {
                    source: SourceRef {
                        ordinal: group.source_ordinal as usize,
                        name: group.source_name.clone(),
                    },
                    rows: group.rows,
                    origin: group.origin,
                },
            });
        }
        active.push(Reverse((group.rows.end(), index)));
    }

    if !issues.is_empty() {
        return Err(MergeError::Rejected(issues));
    }

    // Plan is clean: encode the merged archive. This is the first write to
    // the destination.
    let version = Version::from_byte(canonical.info.schema_version, 0)?;
    let schema = Schema::new(version, canonical_columns.clone(), &options.limits)?;
    let mut writer = ArchiveWriter::new(output, schema, options.limits.clone())?;

    let mut records = Vec::with_capacity(planned.len());
    let mut total_rows = 0u64;
    for group in &planned {
        let cells = group
            .canonical_cells
            .as_ref()
            .expect("schema compatibility was validated");
        let count = u32::try_from(group.rows.count()).map_err(|_| {
            MergeError::Failed(Fault::new(
                Code::Limit,
                group.origin.offset,
                "merged group row count exceeds format",
            ))
        })?;
        let entry = writer.append(group.rows.start(), count, cells)?;
        total_rows = total_rows.saturating_add(group.rows.count());
        records.push(ProvenanceRecord {
            source: group.source_ordinal,
            source_rows: group.rows,
            source_origin: group.origin,
            merged_rows: entry.rows,
            merged_origin: entry.origin,
        });
    }

    let catalog = ProvenanceCatalog {
        sources: scans.into_iter().map(|scan| scan.info).collect(),
        records,
    };
    let payload = catalog.encode(&options.limits)?;
    writer.append_provenance(&payload)?;
    writer.finish(options.indexed)?;

    Ok(MergeReport {
        catalog,
        groups: planned.len(),
        rows: total_rows,
    })
}

fn scan_source<R: Read + Seek>(
    source: MergeSource<R>,
    ordinal: u16,
    options: &MergeOptions,
) -> WireResult<SourceScan> {
    let MergeSource { name, mut reader } = source;
    let (size, fingerprint) = provenance::fingerprint_file(&mut reader)?;

    let read_options = Options {
        limits: options.limits.clone(),
        query: Query {
            range: None,
            columns: None,
        },
        damage: Damage::Stop,
    };
    let mut reader = SeekReader::open(reader, read_options, options.index_mode)?;
    let schema = reader.schema().clone();

    let mut groups = Vec::new();
    let mut group_count = 0u32;
    while let Some(event) = reader.next_event()? {
        match event {
            Event::Data(batch) => {
                group_count = group_count.saturating_add(1);
                groups.push(ScannedGroup {
                    rows: batch.span(),
                    origin: batch.origin(),
                    column_ids: batch.columns().to_vec(),
                    cells: batch.into_cells(),
                });
            }
            Event::Gap(gap) => return Err(gap.fault),
        }
    }

    Ok(SourceScan {
        info: SourceInfo {
            ordinal,
            name,
            size,
            fingerprint,
            schema_version: schema.version.byte(),
            columns: schema.columns().to_vec(),
            group_count,
        },
        groups,
    })
}
