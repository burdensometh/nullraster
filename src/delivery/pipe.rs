use std::collections::BTreeSet;
use std::io::{BufRead, Read, Seek, Write};

use crate::archive::{ArchiveWriter, IndexMode, Options, SeekReader, StreamReader};
use crate::meter::{Allocation, Evidence, Limits};
use crate::rows::{Column, Event, Query, Schema};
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
    let aliases = options.aliases.clone();
    let limits = options.limits.clone();
    let mut reader = SeekReader::open(input, options, mode)?;
    let manifest = manifest(reader.schema(), &access, aliases.as_deref(), &limits)?;
    let mut exchange = ExchangeWriter::new(output, manifest, limits)?;
    while let Some(event) = reader.next_event()? {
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
    let aliases = options.aliases.clone();
    let limits = options.limits.clone();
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
            open_exchange(&mut output, &mut exchange, schema, &access, aliases.as_deref(), &limits)?
                .write_event(&event)
        })?;
    }
    reader.finish()?;
    let schema = reader.schema()
        .ok_or_else(|| Fault::new(Code::Schema, 0, "archive did not provide a schema"))?;
    open_exchange(&mut output, &mut exchange, schema, &access, aliases.as_deref(), &limits)?;
    let no_exchange = || Fault::new(Code::State, reader.position(), "exchange writer unavailable");
    let (_, summary) = exchange.ok_or_else(no_exchange)?.finish()?;
    Ok(Transfer {
        exchange: summary,
        source: reader.evidence().clone(),
    })
}

fn open_exchange<'a, W: Write>(
    output: &mut Option<W>,
    current: &'a mut Option<ExchangeWriter<W>>,
    schema: &Schema,
    query: &Query,
    aliases: Option<&[Option<String>]>,
    limits: &Limits,
) -> Result<&'a mut ExchangeWriter<W>> {
    if current.is_none() {
        let writer = output.take()
            .ok_or_else(|| Fault::new(Code::State, 0, "exchange destination was consumed"))?;
        let manifest = manifest(schema, query, aliases, limits)?;
        *current = Some(ExchangeWriter::new(writer, manifest, limits.clone())?);
    }
    Ok(current.as_mut().expect("exchange initialized"))
}

fn manifest(
    schema: &Schema,
    query: &Query,
    aliases: Option<&[Option<String>]>,
    limits: &Limits,
) -> Result<Manifest> {
    let plan = query.compile(schema, limits)?;
    Manifest::with_aliases(schema, plan.ids(), aliases, query.range, limits)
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
    let mut seen = BTreeSet::new();
    let mut slots = Vec::new();
    let mut columns = Vec::new();
    limits.reserve(Allocation::Columns, &mut slots, manifest.columns.len(), 0)?;
    limits.reserve(Allocation::Columns, &mut columns, manifest.columns.len(), 0)?;
    for (position, column) in manifest.columns.iter().enumerate() {
        if seen.insert(column.id) {
            slots.push(position);
            columns.push(Column { id: column.id, name: column.name.clone() });
        }
    }
    let schema = Schema::new(manifest.version, columns, &limits)?;
    let mut writer = ArchiveWriter::new(output, schema, limits.clone())?;
    while let Some(event) = reader.next_event()? {
        match event {
            Event::Data(batch) => {
                let count = u32::try_from(batch.span().count()).map_err(|_| {
                    Fault::new(Code::Limit, batch.origin().offset, "batch cannot fit in a group")
                })?;
                if slots.len() == batch.width() {
                    writer.append(batch.span().start(), count, batch.cells())?;
                } else {
                    let offset = batch.origin().offset;
                    let required = limits.cell_count(count as usize, slots.len(), offset)?;
                    let mut cells = Vec::new();
                    limits.reserve(Allocation::RowCells, &mut cells, required, offset)?;
                    for (_, row) in batch.rows() {
                        cells.extend(slots.iter().map(|&slot| row[slot]));
                    }
                    writer.append(batch.span().start(), count, &cells)?;
                }
            }
            Event::Gap(gap) => {
                return Err(Fault::new(
                    Code::Export,
                    gap.origin.offset,
                    "cannot encode uncertain rows as present data",
                ));
            }
        }
    }
    writer.finish(indexed)
}
