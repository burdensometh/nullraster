use std::io::Cursor;

use nullraster::archive::{reindex, Damage, IndexMode, Options, SeekReader, StreamReader};
use nullraster::delivery::{export_seek, export_stream, pack_sparse, pack_table, ExchangeReader};
use nullraster::meter::{Coverage, Limits};
use nullraster::rows::{Cell, Event, Query, RowSpan, GROUP_PREFIX};
use nullraster::wire::{crc32, Code, Fault, FRAME_HEADER, TRAILER_LEN};

const TABLE: &[u8] = include_bytes!("../samples/telemetry.tsv");
const LEGACY: &[u8] = include_bytes!("../samples/legacy.tsv");
const SPARSE: &[u8] = include_bytes!("../samples/sparse.tsv");

fn source(indexed: bool) -> Vec<u8> {
    pack_table(TABLE, Vec::new(), Limits::default(), indexed).unwrap()
}

fn push_at(bytes: &[u8], cuts: &[usize], options: Options) -> (Vec<Event>, Option<Fault>) {
    let mut result = Vec::new();
    let mut stream = StreamReader::new(options);
    let mut prior = 0;
    for cut in cuts.iter().copied().chain(std::iter::once(bytes.len())) {
        let step = stream.push(&bytes[prior..cut], |event| {
            result.push(event);
            Ok(())
        });
        if let Err(fault) = step {
            return (result, Some(fault));
        }
        prior = cut;
    }
    let finish = stream.finish().err();
    (result, finish)
}

fn first_group(bytes: &[u8]) -> usize {
    let reader = SeekReader::open(Cursor::new(bytes), Options::default(), IndexMode::Rebuild).unwrap();
    reader.index().entries()[0].origin.offset as usize
}

fn resign_group(bytes: &mut [u8], offset: usize) {
    let len = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
    let start = offset + FRAME_HEADER;
    let crc = crc32(&bytes[start..start + len]);
    bytes[offset + 8..offset + 12].copy_from_slice(&crc.to_le_bytes());
    let crc = crc32(&bytes[offset..offset + 12]);
    bytes[offset + 12..start].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn all_single_split_positions_and_one_byte_feeds_have_identical_rows() {
    let bytes = source(true);
    let (baseline, fault) = push_at(&bytes, &[], Options::default());
    assert_eq!(fault, None);
    assert_eq!(baseline.len(), 2);
    let Event::Data(first) = &baseline[0] else { panic!("expected data") };
    assert_eq!(first.columns(), &[7, 2, 19]);
    assert_eq!(first.row(10), Some([Cell::Value(100000), Cell::Null, Cell::Absent].as_slice()));
    assert_eq!(first.row(11), Some([Cell::Null, Cell::Absent, Cell::Absent].as_slice()));
    assert_eq!(first.row(12), Some([Cell::Value(100002), Cell::Value(0), Cell::Absent].as_slice()));
    for at in 0..=bytes.len() {
        assert_eq!(push_at(&bytes, &[at], Options::default()), (baseline.clone(), None), "cut {at}");
    }
    let cuts: Vec<_> = (1..bytes.len()).collect();
    assert_eq!(push_at(&bytes, &cuts, Options::default()), (baseline, None));
}

#[test]
fn bounded_range_validates_only_relevant_payloads_with_duplicate_projection() {
    let mut bytes = source(true);
    let first = first_group(&bytes);
    bytes[first + FRAME_HEADER + GROUP_PREFIX + 16] ^= 1;
    let options = Options {
        query: Query { range: Some(RowSpan::new(21, 22).unwrap()), columns: Some(vec![7, 2, 7]) },
        limits: Limits { cells: 3, ..Limits::default() },
        ..Options::default()
    };
    let range_expected = [Cell::Value(-5), Cell::Null, Cell::Value(-5)];
    let mut seek = SeekReader::open(Cursor::new(&bytes), options.clone(), IndexMode::Required).unwrap();
    let Event::Data(batch) = seek.next_event().unwrap().unwrap() else { panic!("expected data") };
    assert_eq!(batch.row(21), Some(range_expected.as_slice()));
    assert!(seek.next_event().unwrap().is_none());
    assert_eq!(seek.evidence().metrics.groups_skipped, 1);
    // The duplicate projection slot does not add decode work: two distinct
    // source columns over one row give a two-cell decode peak.
    assert_eq!(seek.evidence().metrics.peak_cells, 2);

    let mut streamed = Vec::new();
    let report = export_stream(Cursor::new(&bytes), &mut streamed, options, 1).unwrap();
    assert_eq!(report.source.metrics.groups_skipped, 1);
    let mut decoded = ExchangeReader::new(Cursor::new(&streamed), Limits::default()).unwrap();
    let Event::Data(from_stream) = decoded.next_event().unwrap().unwrap() else { panic!("expected data") };
    assert_eq!(batch, from_stream);
    assert_eq!(decoded.finish().unwrap().rows, 1);
}

#[test]
fn zero_run_has_stable_original_offset_and_report_preserves_next_group() {
    let mut bytes = source(false);
    let group = first_group(&bytes);
    let corrupt_at = group + FRAME_HEADER + GROUP_PREFIX + 16 + 1;
    bytes[corrupt_at] = 0;
    resign_group(&mut bytes, group);
    for cut in 0..=bytes.len() {
        let (events, fault) = push_at(&bytes, &[cut], Options::default());
        assert!(events.is_empty());
        let fault = fault.unwrap();
        assert_eq!((fault.code, fault.offset), (Code::Run, corrupt_at as u64));
        let options = Options { damage: Damage::Report, ..Options::default() };
        let (events, fault) = push_at(&bytes, &[cut], options);
        assert!(fault.is_none());
        let [Event::Gap(gap), Event::Data(batch)] = events.as_slice() else { panic!("expected gap and data") };
        assert_eq!(gap.span, RowSpan::new(10, 13).unwrap());
        assert_eq!(gap.fault.offset, corrupt_at as u64);
        assert_eq!(batch.span(), RowSpan::new(20, 23).unwrap());
    }
}

#[test]
fn truncated_footer_and_broken_index_recover_without_rewriting_group_bytes() {
    let clean = source(true);
    let mut bytes = clean.clone();
    let corrupt_at = bytes.len() - TRAILER_LEN - 1;
    bytes[corrupt_at] ^= 1;
    let index_offset = u64::from_le_bytes(
        bytes[bytes.len() - TRAILER_LEN + 4..bytes.len() - TRAILER_LEN + 12].try_into().unwrap()
    ) as usize;
    let fault = SeekReader::open(Cursor::new(&bytes), Options::default(), IndexMode::Required).err().unwrap();
    assert_eq!(fault.code, Code::Checksum);
    let mut restored = Vec::new();
    let evidence = reindex(Cursor::new(&bytes), &mut restored, Limits::default()).unwrap();
    assert_eq!(evidence.coverage, Coverage::Rebuilt);
    assert_eq!(restored, clean);
    assert_eq!(&restored[..index_offset], &bytes[..index_offset]);

    let (partial, fault) = push_at(&clean[..clean.len() - 1], &[], Options::default());
    assert_eq!(partial.len(), 2);
    let fault = fault.unwrap();
    assert_eq!((fault.code, fault.offset), (Code::Truncated, (clean.len() - 1) as u64));
}

#[test]
fn sparse_and_dense_writes_have_equivalent_logical_rows_and_legacy_extremes_survive() {
    let dense = source(true);
    let sparse = pack_sparse(SPARSE, Vec::new(), Limits::default(), true).unwrap();
    let (dense_events, fail) = push_at(&dense, &[], Options::default());
    assert_eq!(fail, None);
    let (sparse_events, fail) = push_at(&sparse, &[], Options::default());
    assert_eq!(fail, None);
    assert_eq!(dense_events.len(), sparse_events.len());
    for (dense, sparse) in dense_events.iter().zip(sparse_events.iter()) {
        let (Event::Data(dense), Event::Data(sparse)) = (dense, sparse) else { panic!("expected data") };
        assert_eq!(dense.span(), sparse.span());
        assert_eq!(dense.cells(), sparse.cells());
    }
    let classic = pack_table(LEGACY, Vec::new(), Limits::default(), true).unwrap();
    let mut output = Vec::new();
    let transfer = export_seek(Cursor::new(classic), &mut output, Options::default(), IndexMode::Required).unwrap();
    assert_eq!(transfer.exchange.columns[0].minimum, Some(i64::MIN));
    assert_eq!(transfer.exchange.columns[0].maximum, Some(i64::MAX));
    assert_eq!(transfer.exchange.columns[1].absent, 1);
}

#[test]
fn allocation_rejection_is_distinct_from_recoverable_damage() {
    let bytes = source(true);
    let options = Options {
        limits: Limits { cells: 2, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let (events, error) = push_at(&bytes, &[], options.clone());
    assert!(events.is_empty());
    assert_eq!(error.unwrap().code, Code::Limit);
    let mut indexed = SeekReader::open(Cursor::new(bytes), options, IndexMode::Required).unwrap();
    assert_eq!(indexed.next_event().unwrap_err().code, Code::Limit);
}

#[test]
fn exchange_verification_rejects_wrong_rows_and_incomplete_output() {
    let archive = source(true);
    let mut exchange = Vec::new();
    let options = Options::default();
    let written = export_seek(Cursor::new(archive), &mut exchange, options, IndexMode::Required).unwrap();
    let verified = ExchangeReader::new(Cursor::new(&exchange), Limits::default()).unwrap().finish().unwrap();
    assert_eq!(written.exchange, verified);
    let text = String::from_utf8(exchange).unwrap();
    let edited = text.replace("100002\t0", "100003\t0");
    assert_eq!(
        ExchangeReader::new(Cursor::new(edited.into_bytes()), Limits::default()).unwrap().finish().unwrap_err().code,
        Code::Export
    );
    let length = text.rfind("\nE\t").unwrap() + 1;
    assert_eq!(
        ExchangeReader::new(Cursor::new(&text.as_bytes()[..length]), Limits::default()).unwrap().finish().unwrap_err().code,
        Code::Truncated
    );
}

#[test]
fn an_untrusted_frame_header_stops_even_with_damage_reporting() {
    let mut bytes = source(false);
    let offset = first_group(&bytes);
    bytes[offset + 4] ^= 1;
    let options = Options { damage: Damage::Report, ..Options::default() };
    for cut in [0, offset, offset + 7, bytes.len()] {
        let (events, fault) = push_at(&bytes, &[cut], options.clone());
        assert!(events.is_empty());
        let fault = fault.unwrap();
        assert_eq!((fault.code, fault.offset), (Code::Header, (offset + 12) as u64));
    }
}
