use std::io::Cursor;
use std::path::PathBuf;
use std::process::Command as ProcessCommand;
use std::time::{SystemTime, UNIX_EPOCH};

use nullraster::archive::{Damage, IndexMode, Options, SeekReader};
use nullraster::batch::{
    export_batch, parse_spec, run_batch, BatchConfig, BatchRequest,
};
use nullraster::delivery::{export_seek, pack_table, ExchangeReader};
use nullraster::meter::{Coverage, Limits};
use nullraster::rows::{Cell, Event, Query, RowSpan, GROUP_PREFIX};
use nullraster::wire::{crc32, Code, FRAME_HEADER};

const TABLE: &[u8] = include_bytes!("../samples/telemetry.tsv");

fn archive(indexed: bool) -> Vec<u8> {
    pack_table(TABLE, Vec::new(), Limits::default(), indexed).unwrap()
}

fn span(start: u64, end: u64) -> RowSpan {
    RowSpan::new(start, end).unwrap()
}

fn drain_seek(
    bytes: &[u8],
    range: Option<RowSpan>,
    columns: Option<Vec<u16>>,
    damage: Damage,
    mode: IndexMode,
) -> (Vec<Event>, nullraster::meter::Evidence) {
    let options = Options {
        query: Query { range, columns },
        limits: Limits::default(),
        damage,
    };
    let mut reader = SeekReader::open(Cursor::new(bytes), options, mode).unwrap();
    let mut events = Vec::new();
    while let Some(event) = reader.next_event().unwrap() {
        events.push(event);
    }
    (events, reader.evidence().clone())
}

fn first_group_offset(bytes: &[u8]) -> usize {
    let reader =
        SeekReader::open(Cursor::new(bytes), Options::default(), IndexMode::Rebuild).unwrap();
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

/// First group (rows 10..13) with a zero run length inside stored column 7's
/// state section, outer CRCs re-signed so the semantic decoder reports the
/// stable original fault offset.
fn corrupt_first_group_run() -> (Vec<u8>, u64) {
    let mut bytes = archive(false);
    let group = first_group_offset(&bytes);
    let corrupt_at = group + FRAME_HEADER + GROUP_PREFIX + 16 + 1;
    bytes[corrupt_at] = 0;
    resign_group(&mut bytes, group);
    (bytes, corrupt_at as u64)
}

fn shuffled_requests() -> Vec<BatchRequest> {
    // Deliberately not in row order; column orders and repeats differ.
    vec![
        BatchRequest::new(Some(span(20, 23)), vec![2, 7, 2]).tagged("late"),
        BatchRequest::new(Some(span(11, 22)), vec![7, 2, 7]).tagged("early"),
        BatchRequest::all_columns(None).tagged("all"),
        BatchRequest::new(Some(span(10, 11)), vec![19]).tagged("first"),
    ]
}

#[test]
fn every_request_gets_its_own_window_and_column_order_matching_standalone_export() {
    let bytes = archive(true);
    let requests = shuffled_requests();
    let report = run_batch(
        Cursor::new(&bytes),
        requests.clone(),
        BatchConfig::default(),
    )
    .unwrap();

    assert_eq!(report.deliveries.len(), requests.len());
    assert_eq!(report.deliveries[0].tag.as_deref(), Some("late"));
    assert_eq!(report.deliveries[1].tag.as_deref(), Some("early"));
    assert_eq!(report.deliveries[2].tag.as_deref(), Some("all"));
    assert_eq!(report.deliveries[3].tag.as_deref(), Some("first"));

    for (index, request) in requests.iter().enumerate() {
        let delivery = &report.deliveries[index];
        // The manifest carries exactly this request's window and slot order.
        assert_eq!(delivery.manifest.requested, request.range);
        assert_eq!(
            delivery.manifest.columns.iter().map(|c| c.id).collect::<Vec<_>>(),
            request.columns.clone().unwrap_or_else(|| vec![7, 2, 19]),
        );

        // The event stream is identical to a dedicated single-query reader.
        let (expected, _) = drain_seek(
            &bytes,
            request.range,
            request.columns.clone(),
            Damage::Stop,
            IndexMode::Required,
        );
        assert_eq!(delivery.events, expected, "request {index} event mismatch");

        // And the sealed summary is identical to a standalone exchange export.
        let mut standalone = Vec::new();
        let transfer = export_seek(
            Cursor::new(&bytes),
            &mut standalone,
            Options {
                query: Query { range: request.range, columns: request.columns.clone() },
                limits: Limits::default(),
                damage: Damage::Stop,
            },
            IndexMode::Required,
        )
        .unwrap();
        assert_eq!(delivery.summary, transfer.exchange, "request {index} summary");
        let verified = ExchangeReader::new(Cursor::new(&standalone), Limits::default())
            .unwrap()
            .finish()
            .unwrap();
        assert_eq!(delivery.summary, verified);
    }

    // The repeated-column request keeps duplicate equal slots and the exact
    // clipped rows from the smoke scenario.
    let early = &report.deliveries[1];
    let Event::Data(first) = &early.events[0] else { panic!("expected first early batch") };
    assert_eq!(first.columns(), &[7, 2, 7]);
    assert_eq!(first.span(), span(11, 13));
    assert_eq!(
        first.row(11),
        Some([Cell::Null, Cell::Absent, Cell::Null].as_slice())
    );
    let Event::Data(second) = &early.events[1] else { panic!("expected second early batch") };
    assert_eq!(second.span(), span(20, 22));
    assert_eq!(
        second.row(21),
        Some([Cell::Value(-5), Cell::Null, Cell::Value(-5)].as_slice())
    );
    assert_eq!(early.summary.rows, 4);
}

#[test]
fn overlapping_groups_are_decoded_once_and_ledger_equals_one_union_scan() {
    let bytes = archive(true);
    // First-appearance union order is [19, 7, 2], deliberately not schema order.
    let requests = vec![
        BatchRequest::new(None, vec![19, 7]),
        BatchRequest::new(None, vec![7, 2, 7]),
        BatchRequest::new(None, vec![2]),
    ];
    let config = BatchConfig {
        limits: Limits::default(),
        damage: Damage::Stop,
        index: IndexMode::Required,
    };
    let report = run_batch(Cursor::new(&bytes), requests, config).unwrap();

    assert_eq!(report.evidence.coverage, Coverage::Index);
    assert_eq!(report.evidence.metrics.groups_decoded, 2);
    assert_eq!(report.evidence.metrics.groups_skipped, 0);
    // Each stored column of each group is traversed once: two groups x two
    // stored columns x three rows = 12 raw cells.
    assert_eq!(report.evidence.metrics.raw_cells, 12);

    // The shared ledger must be byte-for-byte and work-for-work equal to a
    // single reader running the union projection over the whole archive.
    let (_, union_evidence) = drain_seek(
        &bytes,
        None,
        Some(vec![19, 7, 2]),
        Damage::Stop,
        IndexMode::Required,
    );
    assert_eq!(report.evidence, union_evidence);

    // It is definitely not three independent scans' worth of physical reads.
    let mut standalone_bytes = 0u64;
    for columns in [vec![19, 7], vec![7, 2, 7], vec![2]] {
        let (_, evidence) = drain_seek(
            &bytes,
            None,
            Some(columns),
            Damage::Stop,
            IndexMode::Required,
        );
        standalone_bytes = standalone_bytes.saturating_add(evidence.metrics.physical_bytes);
    }
    assert!(report.evidence.metrics.physical_bytes < standalone_bytes);
    assert_eq!(
        report.evidence.metrics.physical_bytes,
        union_evidence.metrics.physical_bytes
    );
}

#[test]
fn export_batch_writers_are_independent_verifiable_exchanges() {
    let bytes = archive(true);
    let requests = shuffled_requests();
    let report = run_batch(
        Cursor::new(&bytes),
        requests.clone(),
        BatchConfig::default(),
    )
    .unwrap();

    let outputs: Vec<Vec<u8>> = (0..requests.len()).map(|_| Vec::new()).collect();
    let run = export_batch(
        Cursor::new(&bytes),
        requests.clone(),
        outputs,
        BatchConfig::default(),
    )
    .unwrap();

    assert_eq!(run.writers.len(), requests.len());
    for (index, exchange) in run.writers.iter().enumerate() {
        let mut reader = ExchangeReader::new(Cursor::new(exchange), Limits::default()).unwrap();
        let mut events = Vec::new();
        while let Some(event) = reader.next_event().unwrap() {
            events.push(event);
        }
        let summary = reader.finish().unwrap();
        assert_eq!(events, report.deliveries[index].events, "writer {index} events");
        assert_eq!(summary, report.deliveries[index].summary, "writer {index} summary");
        assert_eq!(run.summaries[index], report.deliveries[index].summary);
    }

    // A single-request batch output is byte-identical to the established
    // single-command export path.
    let early_index = 1;
    let mut standalone = Vec::new();
    export_seek(
        Cursor::new(&bytes),
        &mut standalone,
        Options {
            query: Query { range: Some(span(11, 22)), columns: Some(vec![7, 2, 7]) },
            limits: Limits::default(),
            damage: Damage::Stop,
        },
        IndexMode::Required,
    )
    .unwrap();
    assert_eq!(run.writers[early_index], standalone);

    // Writer count mismatch is a caller error, not a silent truncation.
    let error = export_batch(
        Cursor::new(&bytes),
        requests,
        vec![Vec::new()],
        BatchConfig::default(),
    )
    .unwrap_err();
    assert_eq!(error.code, Code::State);
}

#[test]
fn empty_windows_and_zero_width_projections_have_verifiable_empty_results() {
    let bytes = archive(true);
    let requests = vec![
        BatchRequest::new(Some(span(100, 200)), vec![7, 2]).tagged("far"),
        BatchRequest::new(Some(span(12, 12)), vec![7]).tagged("zero-length"),
        BatchRequest::new(Some(span(0, 9)), vec![19]).tagged("before-archive"),
        BatchRequest::new(Some(span(10, 13)), vec![]).tagged("no-columns"),
    ];
    let report = run_batch(Cursor::new(&bytes), requests.clone(), BatchConfig::default()).unwrap();

    for index in 0..3 {
        let delivery = &report.deliveries[index];
        assert!(delivery.events.is_empty(), "request {index} should have no events");
        assert_eq!(delivery.summary.events, 0);
        assert_eq!(delivery.summary.rows, 0);
        assert_eq!(delivery.summary.lost, 0);
        assert_eq!(delivery.tally.rows, 0);
    }
    // The zero-column request still delivers the group rows as width-zero slots.
    let no_columns = &report.deliveries[3];
    assert_eq!(no_columns.summary.events, 1);
    assert_eq!(no_columns.summary.rows, 3);
    assert!(no_columns.summary.columns.is_empty());

    let outputs: Vec<Vec<u8>> = (0..4).map(|_| Vec::new()).collect();
    let run = export_batch(Cursor::new(&bytes), requests, outputs, BatchConfig::default()).unwrap();
    for (index, exchange) in run.writers.iter().enumerate() {
        let summary = ExchangeReader::new(Cursor::new(exchange), Limits::default())
            .unwrap()
            .finish()
            .unwrap();
        assert_eq!(summary, report.deliveries[index].summary);
    }
    let far_text = String::from_utf8(run.writers[0].clone()).unwrap();
    assert!(far_text.starts_with("NREX\t1\t2\t100\t200\nC\t2\n"));
    assert!(far_text.trim_end().ends_with(&format!("E\t0\t0\t0\t{}", report.deliveries[0].summary.digest)));
    let zero_text = String::from_utf8(run.writers[1].clone()).unwrap();
    assert!(zero_text.starts_with("NREX\t1\t2\t12\t12\n"));
}

#[test]
fn damaged_group_reports_each_request_intersection_with_original_offset() {
    let (bytes, corrupt_at) = corrupt_first_group_run();
    let group_offset = first_group_offset(&bytes) as u64;
    let requests = vec![
        BatchRequest::new(Some(span(10, 13)), vec![7]).tagged("full-group"),
        BatchRequest::new(Some(span(11, 12)), vec![2]).tagged("inner-row"),
        BatchRequest::new(Some(span(10, 11)), vec![7]).tagged("first-row"),
        BatchRequest::new(Some(span(20, 23)), vec![2]).tagged("clean-second"),
        BatchRequest::new(Some(span(15, 18)), vec![7]).tagged("natural-gap"),
    ];
    let config = BatchConfig {
        limits: Limits::default(),
        damage: Damage::Report,
        index: IndexMode::Rebuild,
    };
    let report = run_batch(Cursor::new(&bytes), requests.clone(), config).unwrap();
    let deliveries = &report.deliveries;

    let gap_at = |index: usize| -> (RowSpan, Code, u64, u64) {
        assert_eq!(deliveries[index].events.len(), 1);
        match &deliveries[index].events[0] {
            Event::Gap(gap) => (gap.span, gap.fault.code, gap.fault.offset, gap.origin.offset),
            Event::Data(_) => panic!("expected gap for delivery {index}"),
        }
    };

    let (span0, code0, offset0, origin0) = gap_at(0);
    assert_eq!(span0, span(10, 13));
    assert_eq!(code0, Code::Run);
    assert_eq!(offset0, corrupt_at);
    assert_eq!(origin0, group_offset);

    let (span1, code1, offset1, origin1) = gap_at(1);
    assert_eq!(span1, span(11, 12), "inner request gets its own intersection");
    assert_eq!((code1, offset1, origin1), (Code::Run, corrupt_at, group_offset));

    let (span2, code2, offset2, origin2) = gap_at(2);
    assert_eq!(span2, span(10, 11));
    assert_eq!((code2, offset2, origin2), (Code::Run, corrupt_at, group_offset));

    // The clean second group is still delivered to the request overlapping it.
    assert_eq!(deliveries[3].events.len(), 1);
    match &deliveries[3].events[0] {
        Event::Data(batch) => {
            assert_eq!(batch.span(), span(20, 23));
            assert_eq!(batch.columns(), &[2]);
            assert_eq!(batch.row(20), Some([Cell::Value(4)].as_slice()));
            assert_eq!(batch.row(21), Some([Cell::Null].as_slice()));
            assert_eq!(batch.row(22), Some([Cell::Absent].as_slice()));
        }
        Event::Gap(_) => panic!("second group should decode"),
    }
    assert!(deliveries[4].events.is_empty());
    assert_eq!(deliveries[4].summary.events, 0);

    // Per-request damage accounting follows each intersection, not the group.
    assert_eq!(deliveries[0].tally.lost_rows, 3);
    assert_eq!(deliveries[1].tally.lost_rows, 1);
    assert_eq!(deliveries[2].tally.lost_rows, 1);
    assert_eq!(deliveries[3].tally.lost_rows, 0);
    assert_eq!(deliveries[4].tally.lost_rows, 0);

    // The shared scan decoded the bad group once (failure) and the good one once.
    assert_eq!(report.evidence.metrics.groups_decoded, 1);
    assert_eq!(report.evidence.metrics.gap_rows, 3);

    // Shared ledger equals one Report-mode union scan over the same union [7,2]
    // with full-group bounding windows: shared work is never booked per request.
    let (_, union_evidence) = drain_seek(
        &bytes,
        None,
        Some(vec![7, 2]),
        Damage::Report,
        IndexMode::Rebuild,
    );
    assert_eq!(report.evidence, union_evidence);

    // Every per-request exchange seals and verifies despite the gaps.
    let outputs: Vec<Vec<u8>> = (0..5).map(|_| Vec::new()).collect();
    let run = export_batch(
        Cursor::new(&bytes),
        requests,
        outputs,
        BatchConfig { damage: Damage::Report, index: IndexMode::Rebuild, ..BatchConfig::default() },
    )
    .unwrap();
    for (index, exchange) in run.writers.iter().enumerate() {
        let summary = ExchangeReader::new(Cursor::new(exchange), Limits::default())
            .unwrap()
            .finish()
            .unwrap();
        assert_eq!(summary, deliveries[index].summary, "damaged delivery {index}");
    }
}

#[test]
fn stop_damage_terminates_the_shared_scan() {
    let (bytes, _) = corrupt_first_group_run();
    let requests = vec![
        BatchRequest::new(Some(span(10, 13)), vec![7]),
        BatchRequest::new(Some(span(20, 23)), vec![2]),
    ];
    let error = run_batch(
        Cursor::new(&bytes),
        requests,
        BatchConfig {
            limits: Limits::default(),
            damage: Damage::Stop,
            index: IndexMode::Rebuild,
        },
    )
    .unwrap_err();
    assert_eq!(error.code, Code::Run);
}

#[test]
fn spec_parser_round_trips_a_cli_request_list() {
    let text = "NRBATCH\t1\nR\ta\t11:22\t7,2,7\nR\tb\t*\t\n";
    let requests = parse_spec(text).unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tag.as_deref(), Some("a"));
    assert_eq!(requests[1].columns.as_deref(), Some([].as_slice()));
}

#[test]
fn batch_entry_points_are_available_at_document_and_alias_paths() {
    let bytes = archive(true);
    let requests = vec![BatchRequest::new(Some(span(11, 22)), vec![7, 2, 7])];
    // Crate-root convenience aliases are the same entry points.
    let via_query_alias =
        nullraster::batch_query(Cursor::new(&bytes), requests.clone(), BatchConfig::default())
            .unwrap();
    assert_eq!(via_query_alias.deliveries[0].summary.rows, 4);
    let outputs = vec![Vec::new()];
    let via_export_alias =
        nullraster::batch_export(Cursor::new(&bytes), requests, outputs, BatchConfig::default())
            .unwrap();
    assert_eq!(via_export_alias.summaries[0].rows, 4);
    // The feature module is also re-exported through the archive and delivery
    // entry points for callers that discover it there.
    let _request = nullraster::archive::batch::BatchRequest::all_columns(None);
    let _config = nullraster::delivery::batch::BatchConfig::default();
    let _reader_type: Option<nullraster::archive::batch::BatchReader<Cursor<Vec<u8>>>> = None;
    let _tally = nullraster::delivery::batch::RequestTally::default();
}

// --- CLI integration through the built binary --------------------------------

fn unique_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "nullraster-batch-test-{}-{label}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run_binary(args: &[&str]) -> std::process::Output {
    ProcessCommand::new(env!("CARGO_BIN_EXE_nullraster"))
        .args(args)
        .output()
        .expect("failed to run nullraster binary")
}

#[test]
fn cli_batch_writes_and_verifies_one_exchange_per_request() {
    let dir = unique_dir("happy");
    let archive_path = dir.join("telemetry.nr");
    std::fs::write(&archive_path, archive(true)).unwrap();
    let spec_path = dir.join("requests.tsv");
    std::fs::write(
        &spec_path,
        "NRBATCH\t1\n\
         R\tlate\t20:23\t2,7,2\n\
         R\tearly\t11:22\t7,2,7\n\
         R\tempty\t100:200\t7,2\n",
    )
    .unwrap();
    let outdir = dir.join("out");

    let output = run_binary(&[
        "batch",
        "--spec",
        spec_path.to_str().unwrap(),
        "--outdir",
        outdir.to_str().unwrap(),
        "--evidence",
        archive_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "batch failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("^groups_decoded\t2") || stderr.contains("groups_decoded\t2\n"));
    assert!(stderr.contains("batch_request\t0\tlate\t"));

    for tag in ["late", "early", "empty"] {
        let file = outdir.join(format!("{tag}.nrx"));
        assert!(file.is_file(), "missing {}", file.display());
        let verify = run_binary(&["verify", file.to_str().unwrap()]);
        assert!(
            verify.status.success(),
            "verify {tag} failed: {}",
            String::from_utf8_lossy(&verify.stderr)
        );
    }
    let early = std::fs::read_to_string(outdir.join("early.nrx")).unwrap();
    assert!(early.contains("P\t7\tsignal\nP\t2\tbaseline\nP\t7\tsignal\n"));
    let empty = std::fs::read_to_string(outdir.join("empty.nrx")).unwrap();
    assert!(empty.contains("NREX\t1\t2\t100\t200\n"));
    assert!(empty.lines().last().unwrap().starts_with("E\t0\t0\t0\t"));

    // Re-running against the same outdir must refuse to overwrite.
    let again = run_binary(&[
        "batch",
        "--spec",
        spec_path.to_str().unwrap(),
        "--outdir",
        outdir.to_str().unwrap(),
        archive_path.to_str().unwrap(),
    ]);
    assert!(!again.status.success());
}

#[test]
fn cli_batch_accepts_repeated_inline_requests() {
    let dir = unique_dir("inline");
    let archive_path = dir.join("telemetry.nr");
    std::fs::write(&archive_path, archive(true)).unwrap();
    let outdir = dir.join("inline-out");
    let output = run_binary(&[
        "batch",
        "--outdir",
        outdir.to_str().unwrap(),
        "--request",
        "one|11:22|7,2,7",
        "--request",
        "two|*",
        archive_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "inline batch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    for tag in ["one", "two"] {
        let file = outdir.join(format!("{tag}.nrx"));
        assert!(file.is_file());
        let verify = run_binary(&["verify", file.to_str().unwrap()]);
        assert!(verify.status.success(), "verify {tag}: {}", String::from_utf8_lossy(&verify.stderr));
    }
    let two = std::fs::read_to_string(outdir.join("two.nrx")).unwrap();
    assert!(two.contains("C\t3\nP\t7\tsignal\nP\t2\tbaseline\nP\t19\tunused\n"));
}

#[test]
fn cli_batch_reports_damaged_groups_per_request_and_stop_publishes_nothing() {
    let dir = unique_dir("damage");
    // Indexed archive with one payload byte flipped in the first group, after
    // the verifiable row prefix; the frame payload CRC then fails while outer
    // framing, prefix and index stay intact (a recoverable group fault).
    let mut bytes = archive(true);
    let group = first_group_offset(&bytes);
    bytes[group + FRAME_HEADER + GROUP_PREFIX + 4] ^= 0xFF;
    let bad_path = dir.join("bad.nr");
    std::fs::write(&bad_path, &bytes).unwrap();
    let spec_path = dir.join("damage-requests.tsv");
    std::fs::write(
        &spec_path,
        "NRBATCH\t1\n\
         R\tfull\t10:13\t7\n\
         R\tinner\t11:12\t2\n\
         R\tother\t20:23\t7\n",
    )
    .unwrap();
    let outdir = dir.join("report-out");
    let output = run_binary(&[
        "batch",
        "--spec",
        spec_path.to_str().unwrap(),
        "--outdir",
        outdir.to_str().unwrap(),
        "--damage",
        "report",
        bad_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "report batch should succeed with gaps: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let full = std::fs::read_to_string(outdir.join("full.nrx")).unwrap();
    let inner = std::fs::read_to_string(outdir.join("inner.nrx")).unwrap();
    // G records start at line beginning: clipped span, original group origin,
    // fault category and the original frame-CRC fault offset (group + 8).
    assert!(full.contains(&format!("G\t10\t13\t{group}\t")), "full gap:\n{full}");
    assert!(full.contains(&format!("\tchecksum\t{}\n", group + 8)), "original fault kept:\n{full}");
    assert!(inner.contains(&format!("G\t11\t12\t{group}\t")), "inner gap clipped:\n{inner}");
    assert!(inner.contains(&format!("\tchecksum\t{}\n", group + 8)));
    for tag in ["full", "inner", "other"] {
        let verify = run_binary(&["verify", (outdir.join(format!("{tag}.nrx"))).to_str().unwrap()]);
        assert!(verify.status.success(), "verify damaged {tag}: {}", String::from_utf8_lossy(&verify.stderr));
    }
    let other = std::fs::read_to_string(outdir.join("other.nrx")).unwrap();
    assert!(other.contains("B\t20\t23\t"));

    // Stop mode aborts before publishing any final exchange.
    let stop_dir = dir.join("stop-out");
    let stopped = run_binary(&[
        "batch",
        "--spec",
        spec_path.to_str().unwrap(),
        "--outdir",
        stop_dir.to_str().unwrap(),
        "--damage",
        "stop",
        bad_path.to_str().unwrap(),
    ]);
    assert!(!stopped.status.success());
    let entries: Vec<_> = std::fs::read_dir(&stop_dir).unwrap().collect::<std::io::Result<Vec<_>>>().unwrap();
    assert!(entries.is_empty(), "no staged or published files may remain: {entries:?}");
}

#[test]
fn cli_batch_requires_spec_or_request_and_outdir() {
    let dir = unique_dir("usage");
    let archive_path = dir.join("t.nr");
    std::fs::write(&archive_path, archive(true)).unwrap();
    let missing_spec = run_binary(&["batch", archive_path.to_str().unwrap()]);
    assert_eq!(missing_spec.status.code(), Some(2));

    let missing_outdir = run_binary(&[
        "batch",
        "--request",
        "a|*|7",
        archive_path.to_str().unwrap(),
    ]);
    assert_eq!(missing_outdir.status.code(), Some(2));

    let unknown_flag = run_binary(&["batch", "--bogus", archive_path.to_str().unwrap()]);
    assert_eq!(unknown_flag.status.code(), Some(2));

    // Per-request windows live in the spec/request records; a global --range
    // does not apply to batch and must be rejected as an inapplicable flag.
    let global_range = run_binary(&[
        "batch",
        "--request",
        "a|*|7",
        "--range",
        "1:2",
        archive_path.to_str().unwrap(),
    ]);
    assert_eq!(global_range.status.code(), Some(2));
}
