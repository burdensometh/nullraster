use std::io::{Read, Seek, SeekFrom, Write};

use crate::meter::{Allocation, Evidence, Limits};
use crate::rows::Query;
use crate::wire::{
    checked_end, make_header, read_exact_at, Code, Fault, FrameKind, Result, Trailer,
    FRAME_HEADER, TRAILER_LEN,
};

use super::{Damage, Index, IndexMode, Options, SeekReader, StreamReader};

pub fn reindex<R: Read + Seek, W: Write>(source: R, mut target: W, limits: Limits) -> Result<Evidence> {
    let options = Options {
        limits: limits.clone(),
        query: Query {
            range: None,
            columns: Some(Vec::new()),
            filter: None,
        },
        damage: Damage::Stop,
    };
    let mut reader = SeekReader::open(source, options.clone(), IndexMode::Recover)?;
    while reader.next_event()?.is_some() {}
    let mut evidence = reader.evidence().clone();
    let cut = reader.index().tail();
    let index = reader.index().encode(&limits, cut)?;
    let header = make_header(FrameKind::Index, &index, cut)?;
    let span = index.len().checked_add(FRAME_HEADER)
        .and_then(|size| u32::try_from(size).ok())
        .ok_or_else(|| Fault::new(Code::Limit, cut, "new index span exceeds footer capacity"))?;
    let footer = Trailer { index_offset: cut, index_span: span };
    let index_end = checked_end(cut, span as usize)?;
    checked_end(index_end, TRAILER_LEN)?;

    let expected = reader.index().clone();
    let mut source = reader.into_inner();
    source.seek(SeekFrom::Start(0)).map_err(|error| Fault::io(error, 0))?;
    let mut copy_options = options;
    copy_options.limits.work = limits.work.saturating_sub(evidence.metrics.work);
    let repeated = copy_prefix(&mut source, &mut target, cut, copy_options, &expected)?;
    let metrics = &mut evidence.metrics;
    metrics.physical_bytes = metrics.physical_bytes.saturating_add(repeated.metrics.physical_bytes);
    metrics.payload_bytes = metrics.payload_bytes.saturating_add(repeated.metrics.payload_bytes);
    metrics.peak_frame_bytes = metrics.peak_frame_bytes.max(repeated.metrics.peak_frame_bytes);
    metrics.peak_working_bytes = metrics.peak_working_bytes.max(repeated.metrics.peak_working_bytes);
    metrics.work += repeated.metrics.work;
    metrics.operations.combine(&repeated.metrics.operations);
    limits.check(Allocation::Frame, index.len(), cut)?;
    write_at(&mut target, &header, cut)?;
    write_at(&mut target, &index, cut + FRAME_HEADER as u64)?;
    write_at(&mut target, &footer.encode(), index_end)?;
    target.flush().map_err(|error| Fault::io(error, index_end))?;
    Ok(evidence)
}

fn copy_prefix(
    source: &mut impl Read,
    target: &mut impl Write,
    end: u64,
    options: Options,
    expected: &Index,
) -> Result<Evidence> {
    let mut observer = StreamReader::new(options);
    let mut buffer = [0u8; 16 * 1024];
    let mut offset = 0;
    while offset < end {
        let length = (end - offset).min(buffer.len() as u64) as usize;
        let block = &mut buffer[..length];
        read_exact_at(source, block, offset)?;
        observer.push(block, |_| Ok(()))?;
        write_at(target, block, offset)?;
        offset += length as u64;
    }
    observer.finish()?;
    if observer.index() != Some(expected) {
        return Err(Fault::new(
            Code::Index,
            end,
            "source groups changed during index replacement",
        ));
    }
    Ok(observer.evidence().clone())
}

pub(super) fn write_at(output: &mut impl Write, mut bytes: &[u8], mut offset: u64) -> Result<()> {
    while !bytes.is_empty() {
        match output.write(bytes) {
            Ok(0) => {
                return Err(Fault::new(
                    Code::Io,
                    offset,
                    "output stopped before frame completed",
                ));
            }
            Ok(written) => {
                offset = checked_end(offset, written)?;
                bytes = &bytes[written..];
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(Fault::io(error, offset)),
        }
    }
    Ok(())
}
