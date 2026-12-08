use std::io::{BufRead, Read, Seek, Write};

use crate::archive::{ArchiveWriter, IndexMode, Options, SeekReader, StreamReader};
use crate::meter::{Evidence, Limits};
use crate::rows::{position_map, Batch, Column, Event, Filter, FilteredBatch, Query, Schema};
use crate::wire::{Code, Fault, Result};

use super::{ExchangeReader, ExchangeWriter, Manifest, Summary, TableReader};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transfer {
    pub exchange: Summary,
    pub source: Evidence,
}

pub fn export_seek(
    input: impl Read + Seek,
    output: impl Write,
    options: Options,
    mode: IndexMode,
) -> Result<Transfer> {
    let access = options.query.clone();
    let limits = options.limits.clone();
    let filter = access.filter.clone();
    let mut reader = SeekReader::open(input, options, mode)?;
    let manifest = manifest(reader.schema(), &access, &limits)?;
    let output_ids: Vec<u16> = manifest.ids().collect();
    let mut exchange = ExchangeWriter::new(output, manifest, limits)?;
    while let Some(event) = reader.next_event()? {
        let event = apply_filter(event, filter.as_ref(), &output_ids)?;
        exchange.write_event(&event)?;
    }
    let (_, summary) = exchange.finish()?;
    Ok(Transfer {
        exchange: summary,
        source: reader.evidence().clone(),
    })
}

pub fn export_stream(
    mut input: impl Read,
    output: impl Write,
    options: Options,
    chunk_bytes: usize,
) -> Result<Transfer> {
    if !(1..=1024 * 1024).contains(&chunk_bytes) {
        return Err(Fault::new(Code::Limit, 0, "stream read size must be 1–1048576 bytes"));
    }
    let access = options.query.clone();
    let limits = options.limits.clone();
    let filter = access.filter.clone();
    let mut reader = StreamReader::new(options);
    let mut buffer = Vec::new();
    buffer.try_reserve_exact(chunk_bytes)
        .map_err(|_| Fault::new(Code::Limit, 0, "stream read buffer unavailable"))?;
    buffer.resize(chunk_bytes, 0);
    let mut output = Some(output);
    let mut exchange = None;
    loop {
        let count = match input.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(Fault::io(error, reader.position())),
        };
        reader.push_records(&buffer[..count], |schema, event| {
            let writer = open_exchange(&mut output, &mut exchange, schema, &access, &limits)?;
            let output_ids: Vec<u16> = writer.manifest().ids().collect();
            let event = apply_filter(event, filter.as_ref(), &output_ids)?;
            writer.write_event(&event)
        })?;
    }
    reader.finish()?;
    let schema = reader.schema()
        .ok_or_else(|| Fault::new(Code::Schema, 0, "archive did not provide a schema"))?;
    open_exchange(&mut output, &mut exchange, schema, &access, &limits)?;
    let no_exchange = || Fault::new(Code::State, reader.position(), "exchange writer unavailable");
    let (_, summary) = exchange.ok_or_else(no_exchange)?.finish()?;
    Ok(Transfer {
        exchange: summary,
        source: reader.evidence().clone(),
    })
}

/// Classify one archive event through the export filter. Data batches decoded
/// with the wide projection become [`Event::Filtered`] carrying only the
/// requested projection cells for passing rows and `None` for excluded rows.
/// Gap events (damaged groups) pass through unchanged: those rows cannot be
/// judged and are reported as gaps.
pub fn apply_filter(event: Event, filter: Option<&Filter>, output_ids: &[u16]) -> Result<Event> {
    let Some(filter) = filter.filter(|filter| !filter.is_empty()) else {
        return Ok(event);
    };
    match event {
        Event::Data(batch) => Ok(Event::Filtered(filter_batch(&batch, filter, output_ids)?)),
        other => Ok(other),
    }
}

fn filter_batch(batch: &Batch, filter: &Filter, output_ids: &[u16]) -> Result<FilteredBatch> {
    let positions = position_map(batch.columns());
    for condition in &filter.conditions {
        if !positions.contains_key(&condition.column) {
            return Err(Fault::new(
                Code::Column,
                batch.origin().offset,
                format!("filter column {} was not decoded for this group", condition.column),
            ));
        }
    }
    for id in output_ids {
        if !positions.contains_key(id) {
            return Err(Fault::new(
                Code::State,
                batch.origin().offset,
                "decoded batch is missing a projected column",
            ));
        }
    }
    let count = usize::try_from(batch.span().count())
        .map_err(|_| Fault::new(Code::Limit, batch.origin().offset, "batch row count cannot be represented"))?;
    let mut rows = Vec::with_capacity(count);
    for (_number, cells) in batch.rows() {
        if filter.evaluate(cells, &positions) {
            let mut projected = Vec::with_capacity(output_ids.len());
            for id in output_ids {
                let position = positions[id];
                projected.push(cells[position]);
            }
            rows.push(Some(projected));
        } else {
            rows.push(None);
        }
    }
    FilteredBatch::new(batch.span(), batch.origin(), output_ids.to_vec(), rows)
}

fn open_exchange<'a, W: Write>(
    output: &mut Option<W>,
    current: &'a mut Option<ExchangeWriter<W>>,
    schema: &Schema,
    query: &Query,
    limits: &Limits,
) -> Result<&'a mut ExchangeWriter<W>> {
    if current.is_none() {
        let writer = output.take()
            .ok_or_else(|| Fault::new(Code::State, 0, "exchange destination was consumed"))?;
        *current = Some(ExchangeWriter::new(writer, manifest(schema, query, limits)?, limits.clone())?);
    }
    Ok(current.as_mut().expect("exchange initialized"))
}

fn manifest(schema: &Schema, query: &Query, limits: &Limits) -> Result<Manifest> {
    let plan = query.compile(schema, limits)?;
    Manifest::from_schema(
        schema,
        plan.ids(),
        query.range,
        query.filter.clone(),
        limits,
    )
}

pub fn pack_table<R: BufRead, W: Write>(
    input: R,
    output: W,
    limits: Limits,
    indexed: bool,
) -> Result<W> {
    let mut table = TableReader::new(input, limits.clone())?;
    let mut writer = ArchiveWriter::new(output, table.schema().clone(), limits)?;
    while let Some(group) = table.next_group()? {
        writer.append_scaled(
            group.span.start(),
            group.span.count() as u32,
            &group.cells,
            &group.scales,
        )?;
    }
    writer.finish(indexed)
}

pub fn pack_exchange<R: BufRead, W: Write>(
    input: R,
    output: W,
    limits: Limits,
    indexed: bool,
) -> Result<W> {
    let mut reader = ExchangeReader::new(input, limits.clone())?;
    let manifest = reader.manifest();
    let columns = manifest.columns.iter().map(|column| Column {
        id: column.id,
        name: column.name.clone(),
    }).collect();
    let schema = Schema::new(manifest.version, columns, &limits)?;
    let mut writer = ArchiveWriter::new(output, schema, limits)?;
    while let Some(event) = reader.next_event()? {
        match event {
            Event::Data(batch) => {
                let count = u32::try_from(batch.span().count()).map_err(|_| {
                    Fault::new(Code::Limit, batch.origin().offset, "batch cannot fit in a group")
                })?;
                writer.append(batch.span().start(), count, batch.cells())?;
            }
            Event::Gap(gap) => {
                return Err(Fault::new(
                    Code::Export,
                    gap.origin.offset,
                    "cannot encode uncertain rows as present data",
                ));
            }
            Event::Filtered(batch) => {
                return Err(Fault::new(
                    Code::Export,
                    batch.origin().offset,
                    "filtered exchange excludes rows and cannot be repacked as a complete archive",
                ));
            }
        }
    }
    writer.finish(indexed)
}
