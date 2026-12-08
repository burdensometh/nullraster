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
    assert_eq!(seek.evidence().metrics.peak_cells, 3);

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

// A group whose declared payload exceeds the frame buffer quota must not
// abort report mode: it leaves a gap over its original row interval while
// the following legal groups keep being delivered.
#[test]
fn oversize_group_reports_gap_and_keeps_delivering_later_groups() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    assert!(payload_len >= GROUP_PREFIX);
    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let (events, fault) = push_at(&bytes, &[], options.clone());
    assert!(fault.is_none(), "report mode must survive an oversize group: {fault:?}");
    let [Event::Gap(gap), Event::Data(batch)] = events.as_slice() else {
        panic!("expected oversize gap followed by the next group, got {events:?}");
    };
    assert_eq!(gap.span, RowSpan::new(10, 13).unwrap());
    assert_eq!(gap.origin.offset, group as u64);
    assert_eq!(gap.origin.end, (group + FRAME_HEADER + payload_len) as u64);
    assert_eq!((gap.fault.code, gap.fault.offset), (Code::Limit, (group + 4) as u64));
    assert_eq!(batch.span(), RowSpan::new(20, 23).unwrap());

    // Stop mode still treats the same oversize frame as a terminal resource
    // fault, before any event is produced.
    let stop = Options { damage: Damage::Stop, ..options };
    let (events, fault) = push_at(&bytes, &[], stop);
    assert!(events.is_empty());
    assert_eq!((fault.unwrap().code), Code::Limit);
}

// The recovery path must give the exact same events no matter how the input
// bytes are split across pushes.
#[test]
fn oversize_recovery_is_stable_under_every_input_split() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let (baseline, fault) = push_at(&bytes, &[], options.clone());
    assert!(fault.is_none());
    assert_eq!(baseline.len(), 2);
    for cut in 0..=bytes.len() {
        assert_eq!(push_at(&bytes, &[cut], options.clone()), (baseline.clone(), None), "cut {cut}");
    }
    let cuts: Vec<_> = (1..bytes.len()).collect();
    assert_eq!(push_at(&bytes, &cuts, options), (baseline, None));
}

// The retained frame buffer may only hold the configured payload quota plus
// the fixed 16-byte frame header, even while draining an oversize body.
#[test]
fn oversize_drain_never_buffers_more_than_quota_plus_header() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let quota = payload_len / 2;
    assert!(quota >= GROUP_PREFIX);
    let options = Options {
        limits: Limits { frame_bytes: quota, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let mut stream = StreamReader::new(options);
    let mut events = Vec::new();
    // One-byte feeds maximise the chance of observing transient buffering.
    for (index, byte) in bytes.iter().enumerate() {
        stream.push(std::slice::from_ref(byte), |event| {
            events.push(event);
            Ok(())
        }).unwrap_or_else(|fault| panic!("push {index} failed: {fault:?}"));
        assert!(
            stream.buffered_bytes() <= quota + FRAME_HEADER,
            "buffered {} bytes at {index}, quota {quota} plus header {FRAME_HEADER}",
            stream.buffered_bytes(),
        );
    }
    stream.finish().unwrap();
    assert_eq!(events.len(), 2);
    // Both groups exceed the tight quota, so each is recovered as a gap; the
    // point of the test is that neither ever forced an over-quota buffer.
    assert!(events.iter().all(|event| matches!(event, Event::Gap(_))));
    // The observed peak frame footprint is bounded by quota + fixed header.
    assert!(stream.evidence().metrics.peak_frame_bytes <= quota + FRAME_HEADER);
    assert_eq!(stream.evidence().metrics.gap_rows, 6);
    assert_eq!(stream.evidence().metrics.delivered_rows, 0);
}

// Content damage inside an oversize group is reported as a checksum fault,
// distinct from the plain quota overrun category.
#[test]
fn damaged_oversize_group_is_distinct_from_a_clean_oversize_group() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let mut damaged = bytes.clone();
    let payload_start = group + FRAME_HEADER;
    // Flip a byte beyond the retained prefix, then re-sign only the outer
    // header so framing stays trusted while the payload CRC must mismatch.
    damaged[payload_start + GROUP_PREFIX + 5] ^= 0xff;
    let header_crc = crc32(&damaged[group..group + 12]);
    damaged[group + 12..group + 16].copy_from_slice(&header_crc.to_le_bytes());

    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let (clean_events, clean_fault) = push_at(&bytes, &[], options.clone());
    assert!(clean_fault.is_none());
    let Event::Gap(clean_gap) = &clean_events[0] else { panic!("expected gap") };
    assert_eq!(clean_gap.fault.code, Code::Limit);

    for cut in 0..=damaged.len() {
        let (events, fault) = push_at(&damaged, &[cut], options.clone());
        assert!(fault.is_none(), "cut {cut}");
        let [Event::Gap(gap), Event::Data(batch)] = events.as_slice() else {
            panic!("cut {cut}: expected gap then data, got {events:?}");
        };
        assert_eq!(gap.span, clean_gap.span);
        assert_eq!(gap.origin, clean_gap.origin);
        assert_eq!((gap.fault.code, gap.fault.offset), (Code::Checksum, (group + 8) as u64));
        assert_eq!(batch.span(), RowSpan::new(20, 23).unwrap());
    }
}

// An oversize group whose retained prefix itself fails verification cannot
// establish its row interval: the reader must raise an explicit header fault
// instead of manufacturing a gap with an unreliable boundary.
#[test]
fn oversize_group_with_unverifiable_prefix_is_an_explicit_error() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let mut broken = bytes.clone();
    let payload_start = group + FRAME_HEADER;
    // Corrupt a prefix field covered by the prefix CRC (first 16 payload
    // bytes), then keep only the outer header trustworthy.
    broken[payload_start] ^= 0x01;
    let header_crc = crc32(&broken[group..group + 12]);
    broken[group + 12..group + 16].copy_from_slice(&header_crc.to_le_bytes());

    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    // Only cuts that already deliver the full 20-byte prefix can have its CRC
    // checked; earlier cuts legitimately report truncation instead.
    let prefix_complete = group + FRAME_HEADER + GROUP_PREFIX;
    for cut in (prefix_complete..=broken.len()).step_by(7) {
        let (events, fault) = push_at(&broken[..cut], &[], options.clone());
        assert!(events.is_empty(), "cut {cut} must not emit events");
        let fault = fault.unwrap();
        assert_eq!(fault.code, Code::Header, "cut {cut}");
    }
}

// When the input ends while an oversize group is still draining, the fault
// must name the physical end of the supplied bytes and no gap may be
// announced before the boundary is actually confirmed.
#[test]
fn truncated_oversize_group_reports_end_position_without_early_gap() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let group_end = group + FRAME_HEADER + payload_len;
    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    // Every cut strictly inside the group (from its first header byte up to
    // but excluding its clean end) leaves the oversize body incomplete. A cut
    // exactly at the group offset contains no frame header at all and is
    // indistinguishable from a clean frame boundary, so it is excluded.
    for cut in (group + 1..group_end).step_by(3) {
        let (events, fault) = push_at(&bytes[..cut], &[], options.clone());
        assert!(events.is_empty(), "cut {cut} delivered an event before the boundary");
        let fault = fault.unwrap();
        assert_eq!((fault.code, fault.offset), (Code::Truncated, cut as u64), "cut {cut}");
    }
    // At the exact group boundary the gap is finally delivered. Cutting one
    // byte earlier still leaves the oversize body incomplete, so the end of
    // the supplied bytes is reported and no gap is emitted.
    let indexed = source(true);
    let indexed_group = first_group(&indexed);
    let indexed_len =
        u32::from_le_bytes(indexed[indexed_group + 4..indexed_group + 8].try_into().unwrap()) as usize;
    let indexed_end = indexed_group + FRAME_HEADER + indexed_len;
    let indexed_options = Options {
        limits: Limits { frame_bytes: indexed_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let (events, fault) = push_at(&indexed[..indexed_end - 1], &[], indexed_options);
    assert!(events.is_empty());
    let fault = fault.unwrap();
    assert_eq!((fault.code, fault.offset), (Code::Truncated, (indexed_end - 1) as u64));

    let (events, fault) = push_at(&bytes[..group_end], &[], options);
    assert!(matches!(events.as_slice(), [Event::Gap(_)]));
    assert!(fault.is_none(), "a non-indexed archive may end right after the recovered group");
}

// A group that falls outside the requested window is skipped exactly as
// before, including when it is oversize: it must not manufacture a gap.
#[test]
fn oversize_group_outside_window_is_skipped_not_gapped() {
    let bytes = source(false);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        query: Query { range: Some(RowSpan::new(20, 23).unwrap()), columns: None },
        ..Options::default()
    };
    let (events, fault) = push_at(&bytes, &[], options);
    assert!(fault.is_none());
    let [Event::Data(batch)] = events.as_slice() else { panic!("expected only the in-window group") };
    assert_eq!(batch.span(), RowSpan::new(20, 23).unwrap());
}

// The streaming exchange carries the oversize gap through verbatim and its
// verifier accepts the digest, proving the gap is a first-class record.
#[test]
fn exchange_round_trip_preserves_oversize_gap() {
    let bytes = source(true);
    let group = first_group(&bytes);
    let payload_len = u32::from_le_bytes(bytes[group + 4..group + 8].try_into().unwrap()) as usize;
    let options = Options {
        limits: Limits { frame_bytes: payload_len - 1, ..Limits::default() },
        damage: Damage::Report,
        ..Options::default()
    };
    let mut exchange = Vec::new();
    let transfer = export_stream(Cursor::new(&bytes), &mut exchange, options, 1).unwrap();
    assert_eq!(transfer.source.metrics.gap_rows, 3);
    let mut reader = ExchangeReader::new(Cursor::new(&exchange), Limits::default()).unwrap();
    let gap = reader.next_event().unwrap().unwrap();
    let Event::Gap(gap) = gap else { panic!("expected gap record") };
    assert_eq!((gap.fault.code, gap.fault.offset), (Code::Limit, (group + 4) as u64));
    let following = reader.next_event().unwrap().unwrap();
    assert_eq!(following.span(), RowSpan::new(20, 23).unwrap());
    let summary = reader.finish().unwrap();
    assert_eq!(summary.lost, 3);
    assert_eq!(summary.rows, 3);
}
