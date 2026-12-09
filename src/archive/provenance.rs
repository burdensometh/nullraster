//! Merge lineage catalogs.
//!
//! A [`ProvenanceCatalog`] travels inside a merged archive as a kind-4
//! [`FrameKind::Provenance`] frame, between the last group frame and the
//! index frame. It records, for every merged row range, which input shard
//! supplied it and the range's original byte interval inside that shard,
//! together with the new byte interval in the merged archive. Reopening a
//! merged archive with [`read_provenance`] restores the full lineage without
//! needing the original command arguments.

use std::io::{Read, Seek, SeekFrom, Write};

use crate::meter::{Allocation, Limits};
use crate::rows::{Column, Origin, RowSpan};
use crate::wire::{
    read_exact_at, Cursor, Fault, Frame, FrameHeader, FrameKind, Result, FRAME_HEADER, MAGIC,
};

/// Catalog payload format version.
pub const PROVENANCE_VERSION: u8 = 1;

/// Identity and schema of one input shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceInfo {
    /// Zero-based position of this shard in the merge argument list.
    pub ordinal: u16,
    /// Display name used for the source (the path as supplied on the CLI,
    /// or the test-provided name for in-memory sources).
    pub name: String,
    /// Total byte length of the source archive.
    pub size: u64,
    /// FNV-1a (64-bit) fingerprint of the complete source bytes.
    pub fingerprint: u64,
    /// Archive schema version byte (`1` or `2`).
    pub schema_version: u8,
    /// Columns as declared by the source schema, in the source's own order.
    pub columns: Vec<Column>,
    /// Number of group frames decoded from this source.
    pub group_count: u32,
}

/// One merged group range and its lineage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProvenanceRecord {
    /// [`SourceInfo::ordinal`] of the supplying shard.
    pub source: u16,
    /// Row interval inside the source (absolute coordinates).
    pub source_rows: RowSpan,
    /// Physical group frame interval inside the source file.
    pub source_origin: Origin,
    /// Row interval as stored in the merged archive.
    pub merged_rows: RowSpan,
    /// Physical group frame interval inside the merged archive.
    pub merged_origin: Origin,
}

/// The complete lineage of a merged archive.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProvenanceCatalog {
    pub sources: Vec<SourceInfo>,
    pub records: Vec<ProvenanceRecord>,
}

impl ProvenanceCatalog {
    pub fn encode(&self, limits: &Limits) -> Result<Vec<u8>> {
        limits.check(Allocation::Index, self.sources.len(), 0)?;
        limits.check(Allocation::Index, self.records.len(), 0)?;
        let mut output = Vec::new();
        output.push(PROVENANCE_VERSION);
        output.extend_from_slice(
            &u16::try_from(self.sources.len())
                .map_err(|_| {
                    Fault::new(crate::wire::Code::Limit, 0, "too many provenance sources")
                })?
                .to_le_bytes(),
        );
        for source in &self.sources {
            output.extend_from_slice(&source.ordinal.to_le_bytes());
            let name = source.name.as_bytes();
            let name_len = u32::try_from(name.len())
                .map_err(|_| Fault::new(crate::wire::Code::Limit, 0, "source name is too long"))?;
            output.extend_from_slice(&name_len.to_le_bytes());
            output.extend_from_slice(name);
            output.extend_from_slice(&source.size.to_le_bytes());
            output.extend_from_slice(&source.fingerprint.to_le_bytes());
            output.push(source.schema_version);
            let column_count = u16::try_from(source.columns.len()).map_err(|_| {
                Fault::new(crate::wire::Code::Limit, 0, "source has too many columns")
            })?;
            output.extend_from_slice(&column_count.to_le_bytes());
            limits.check(Allocation::Columns, source.columns.len(), 0)?;
            for column in &source.columns {
                output.extend_from_slice(&column.id.to_le_bytes());
                let name = column.name.as_bytes();
                if name.len() > u8::MAX as usize {
                    return Err(Fault::new(
                        crate::wire::Code::Schema,
                        0,
                        "column name exceeds format length",
                    ));
                }
                output.push(name.len() as u8);
                output.extend_from_slice(name);
            }
            output.extend_from_slice(&source.group_count.to_le_bytes());
        }
        output.extend_from_slice(
            &u32::try_from(self.records.len())
                .map_err(|_| {
                    Fault::new(crate::wire::Code::Limit, 0, "too many provenance records")
                })?
                .to_le_bytes(),
        );
        for record in &self.records {
            output.extend_from_slice(&record.source.to_le_bytes());
            write_span(&mut output, record.source_rows);
            write_origin(&mut output, record.source_origin);
            write_span(&mut output, record.merged_rows);
            write_origin(&mut output, record.merged_origin);
        }
        limits.check(Allocation::Frame, output.len(), 0)?;
        Ok(output)
    }

    pub fn decode(bytes: &[u8], offset: u64, limits: &Limits) -> Result<Self> {
        let mut input = Cursor::new(bytes, offset)?;
        let version = input.u8()?;
        if version != PROVENANCE_VERSION {
            return Err(Fault::new(
                crate::wire::Code::Version,
                offset,
                format!("unknown provenance catalog version {version}"),
            ));
        }
        let source_count = usize::from(input.u16()?);
        limits.check(Allocation::Index, source_count, input.offset())?;
        let mut sources = Vec::new();
        limits.reserve(
            Allocation::Index,
            &mut sources,
            source_count,
            input.offset(),
        )?;
        for _ in 0..source_count {
            let ordinal = input.u16()?;
            let name_len = input.u32()? as usize;
            if name_len > limits.text_line_bytes {
                return Err(Fault::new(
                    crate::wire::Code::Limit,
                    input.offset(),
                    "source name exceeds configured line limit",
                ));
            }
            let name_bytes = input.bytes(name_len)?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| {
                    Fault::new(
                        crate::wire::Code::Schema,
                        input.offset(),
                        "source name is not UTF-8",
                    )
                })?
                .to_owned();
            let size = input.u64()?;
            let fingerprint = input.u64()?;
            let schema_version = input.u8()?;
            let column_count = usize::from(input.u16()?);
            limits.check(Allocation::Columns, column_count, input.offset())?;
            let mut columns = Vec::new();
            limits.reserve(
                Allocation::Columns,
                &mut columns,
                column_count,
                input.offset(),
            )?;
            for _ in 0..column_count {
                let id = input.u16()?;
                let name_len = usize::from(input.u8()?);
                let name = std::str::from_utf8(input.bytes(name_len)?)
                    .map_err(|_| {
                        Fault::new(
                            crate::wire::Code::Schema,
                            input.offset(),
                            "column name is not UTF-8",
                        )
                    })?
                    .to_owned();
                columns.push(Column { id, name });
            }
            let group_count = input.u32()?;
            sources.push(SourceInfo {
                ordinal,
                name,
                size,
                fingerprint,
                schema_version,
                columns,
                group_count,
            });
        }
        let record_count = input.u32()? as usize;
        limits.check(Allocation::Index, record_count, input.offset())?;
        let mut records = Vec::new();
        limits.reserve(
            Allocation::Index,
            &mut records,
            record_count,
            input.offset(),
        )?;
        for _ in 0..record_count {
            let source = input.u16()?;
            let source_rows = read_span(&mut input)?;
            let source_origin = read_origin(&mut input)?;
            let merged_rows = read_span(&mut input)?;
            let merged_origin = read_origin(&mut input)?;
            records.push(ProvenanceRecord {
                source,
                source_rows,
                source_origin,
                merged_rows,
                merged_origin,
            });
        }
        input.end()?;
        Ok(Self { sources, records })
    }

    pub fn source(&self, ordinal: u16) -> Option<&SourceInfo> {
        self.sources.iter().find(|source| source.ordinal == ordinal)
    }
}

fn write_span(output: &mut Vec<u8>, span: RowSpan) {
    output.extend_from_slice(&span.start().to_le_bytes());
    output.extend_from_slice(&span.end().to_le_bytes());
}

fn write_origin(output: &mut Vec<u8>, origin: Origin) {
    output.extend_from_slice(&origin.offset.to_le_bytes());
    output.extend_from_slice(&origin.end.to_le_bytes());
    output.extend_from_slice(&origin.checksum.to_le_bytes());
}

fn read_span(input: &mut Cursor<'_>) -> Result<RowSpan> {
    let start = input.u64()?;
    let end = input.u64()?;
    RowSpan::new(start, end).map_err(|mut fault| {
        fault.offset = input.offset();
        fault
    })
}

fn read_origin(input: &mut Cursor<'_>) -> Result<Origin> {
    let offset = input.u64()?;
    let end = input.u64()?;
    let checksum = input.u32()?;
    if end < offset {
        return Err(Fault::new(
            crate::wire::Code::Index,
            input.offset(),
            "provenance byte interval ends before it starts",
        ));
    }
    Ok(Origin {
        offset,
        end,
        checksum,
    })
}

/// FNV-1a 64-bit over a byte slice, matching the exchange digest family.
pub fn fnv1a64(state: u64, bytes: &[u8]) -> u64 {
    let mut hash = state;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    hash
}

/// Hash a seekable source from its current position; leaves the reader at
/// byte zero and returns `(total_size, fnv1a64_of_all_bytes)`.
pub fn fingerprint_file<R: Read + Seek>(reader: &mut R) -> Result<(u64, u64)> {
    let size = reader
        .seek(SeekFrom::End(0))
        .map_err(|error| Fault::io(error, 0))?;
    reader
        .seek(SeekFrom::Start(0))
        .map_err(|error| Fault::io(error, 0))?;
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let count = match reader.read(&mut buffer) {
            Ok(count) => count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(Fault::io(error, 0)),
        };
        if count == 0 {
            break;
        }
        hash = fnv1a64(hash, &buffer[..count]);
    }
    reader
        .seek(SeekFrom::Start(0))
        .map_err(|error| Fault::io(error, 0))?;
    Ok((size, hash))
}

/// Scan an archive for its provenance frame. Frames are walked physically,
/// so this works regardless of index/footer state and also for archives
/// written without an index. Returns `Ok(None)` for a standard archive that
/// carries no merge catalog.
pub fn read_provenance<R: Read + Seek>(
    input: &mut R,
    limits: &Limits,
) -> Result<Option<ProvenanceCatalog>> {
    let end = input
        .seek(SeekFrom::End(0))
        .map_err(|error| Fault::io(error, 0))?;
    let mut magic = [0u8; MAGIC.len()];
    read_at(input, 0, &mut magic)?;
    if magic != MAGIC {
        return Err(Fault::new(
            crate::wire::Code::Magic,
            0,
            "archive magic mismatch",
        ));
    }
    let mut offset = MAGIC.len() as u64;
    while offset < end {
        if end.saturating_sub(offset) < FRAME_HEADER as u64 {
            return Err(Fault::new(
                crate::wire::Code::Truncated,
                end,
                "incomplete frame header while scanning provenance",
            ));
        }
        let mut header_bytes = [0u8; FRAME_HEADER];
        read_at(input, offset, &mut header_bytes)?;
        let header = FrameHeader::parse(&header_bytes, offset)?;
        if header.end > end {
            return Err(Fault::new(
                crate::wire::Code::Truncated,
                end,
                "frame crosses end of archive while scanning provenance",
            ));
        }
        if header.kind == FrameKind::Provenance {
            if header.length > limits.working_bytes {
                return Err(Fault::new(
                    crate::wire::Code::Limit,
                    header.offset + 4,
                    "provenance frame exceeds working memory limit",
                ));
            }
            let mut payload = vec![0u8; header.length];
            read_at(input, header.payload_offset, &mut payload)?;
            let frame = Frame { header, payload };
            frame.verify()?;
            let catalog = ProvenanceCatalog::decode(&frame.payload, header.payload_offset, limits)?;
            return Ok(Some(catalog));
        }
        offset = header.end;
    }
    Ok(None)
}

fn read_at<R: Read + Seek>(input: &mut R, offset: u64, buffer: &mut [u8]) -> Result<()> {
    input
        .seek(SeekFrom::Start(offset))
        .map_err(|error| Fault::io(error, offset))?;
    read_exact_at(input, buffer, offset)
}

/// Render the catalog as tab-separated tables: one source-identity table
/// followed by one flat lineage record table.
pub fn write_provenance_table<W: Write>(output: &mut W, catalog: &ProvenanceCatalog) -> Result<()> {
    writeln!(
        output,
        "ordinal\tpath\tsize\tfnv1a64\tversion\tcolumns\tgroups"
    )
    .map_err(|error| Fault::io(error, 0))?;
    for source in &catalog.sources {
        let columns = source
            .columns
            .iter()
            .map(|column| format!("{}:{}", column.id, column.name))
            .collect::<Vec<_>>()
            .join(",");
        writeln!(
            output,
            "{}\t{}\t{}\t{:016x}\t{}\t{}\t{}",
            source.ordinal,
            source.name,
            source.size,
            source.fingerprint,
            source.schema_version,
            columns,
            source.group_count,
        )
        .map_err(|error| Fault::io(error, source.size))?;
    }
    writeln!(
        output,
        "record\tsource_ordinal\tsource_path\trow_start\trow_end\tbyte_offset\tbyte_end\tpayload_crc\tmerged_row_start\tmerged_row_end\tmerged_byte_offset\tmerged_byte_end\tmerged_payload_crc"
    )
    .map_err(|error| Fault::io(error, 0))?;
    for (index, record) in catalog.records.iter().enumerate() {
        let path = catalog
            .source(record.source)
            .map(|source| source.name.as_str())
            .unwrap_or("?");
        writeln!(
            output,
            "{index}\t{}\t{}\t{}\t{}\t{}\t{}\t{:08x}\t{}\t{}\t{}\t{}\t{:08x}",
            record.source,
            path,
            record.source_rows.start(),
            record.source_rows.end(),
            record.source_origin.offset,
            record.source_origin.end,
            record.source_origin.checksum,
            record.merged_rows.start(),
            record.merged_rows.end(),
            record.merged_origin.offset,
            record.merged_origin.end,
            record.merged_origin.checksum,
        )
        .map_err(|error| Fault::io(error, record.source_origin.offset))?;
    }
    output.flush().map_err(|error| Fault::io(error, 0))?;
    Ok(())
}
