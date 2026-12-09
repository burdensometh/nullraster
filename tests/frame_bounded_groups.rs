use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use nullraster::archive::{IndexMode, Options, SeekReader, StreamReader};
use nullraster::delivery::{pack_sparse, pack_table};
use nullraster::meter::Limits;
use nullraster::rows::{Cell, Event, Query, RowSpan};
use nullraster::wire::{Code, FRAME_HEADER};

static TEMP_SERIAL: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let serial = TEMP_SERIAL.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "nullraster-{label}-{}-{serial}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Deterministic alternating tri-state record used by the split tests.
/// Returns the text input and the expected absolute-row grid in schema order
/// `[7, 2, 19]`.
fn alternating_record(rows: usize, start: u64) -> (String, Vec<(u64, [Cell; 3])>) {
    let mut text = String::from("NRINPUT\t2\t3\nC\t7\tsignal\nC\t2\tbaseline\nC\t19\tunused\n");
    text.push_str(&format!("G\t{start}\t{rows}\n"));
    let mut expected = Vec::with_capacity(rows);
    for i in 0..rows {
        let row = start + i as u64;
        let i64 = i as i64;
        let c7 = if i % 2 == 0 {
            Cell::Value(100_000 + i64)
        } else {
            Cell::Null
        };
        let c2 = if i % 3 == 0 {
            Cell::Value(-(i64 + 1))
        } else if i % 3 == 1 {
            Cell::Null
        } else {
            Cell::Absent
        };
        let c19 = if i % 7 == 0 {
            Cell::Value(i64 * 1000)
        } else {
            Cell::Absent
        };
        text.push_str(&format!(
            "D\t{row}\t{}\t{}\t{}\n",
            render_cell(c7),
            render_cell(c2),
            render_cell(c19)
        ));
        expected.push((row, [c7, c2, c19]));
    }
    (text, expected)
}

fn render_cell(cell: Cell) -> String {
    match cell {
        Cell::Absent => "-".to_owned(),
        Cell::Null => "~".to_owned(),
        Cell::Value(value) => value.to_string(),
    }
}

fn record_with_values(rows: usize, start: u64, values: &[Cell]) -> String {
    let mut text = String::from("NRINPUT\t2\t1\nC\t1\tsignal\n");
    text.push_str(&format!("G\t{start}\t{rows}\n"));
    for (i, cell) in values.iter().enumerate() {
        text.push_str(&format!(
            "D\t{}\t{}\n",
            start + i as u64,
            render_cell(*cell)
        ));
    }
    text
}

fn push_events(
    bytes: &[u8],
    cuts: &[usize],
    options: Options,
) -> (Vec<Event>, Option<nullraster::wire::Fault>) {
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

fn event_rows(events: &[Event]) -> Vec<(u64, Vec<Cell>)> {
    let mut rows = Vec::new();
    for event in events {
        let Event::Data(batch) = event else {
            panic!("unexpected gap event")
        };
        for (row, cells) in batch.rows() {
            rows.push((row, cells.to_vec()));
        }
    }
    rows
}

fn stream_rows(bytes: &[u8], options: Options) -> Vec<(u64, Vec<Cell>)> {
    let (events, fault) = push_events(bytes, &[], options);
    assert_eq!(fault, None);
    event_rows(&events)
}

fn seek_rows(bytes: &[u8], options: Options, mode: IndexMode) -> Vec<(u64, Vec<Cell>)> {
    let mut reader = SeekReader::open(std::io::Cursor::new(bytes), options, mode).unwrap();
    let mut rows = Vec::new();
    while let Some(event) = reader.next_event().unwrap() {
        if let Event::Data(batch) = event {
            for (row, cells) in batch.rows() {
                rows.push((row, cells.to_vec()));
            }
        }
    }
    rows
}

fn assert_grid(rows: &[(u64, Vec<Cell>)], expected: &[(u64, [Cell; 3])]) {
    assert_eq!(rows.len(), expected.len());
    for ((row, cells), (expected_row, expected_cells)) in rows.iter().zip(expected.iter()) {
        assert_eq!(*row, *expected_row);
        assert_eq!(cells.as_slice(), expected_cells.as_slice(), "row {row}");
    }
}

/// Physically walk every frame and return `(kind, payload_len, group_span)`.
/// Stops at the 20-byte `NRTX` footer when an index was written.
fn frame_layout(bytes: &[u8]) -> Vec<(u8, usize, Option<RowSpan>)> {
    assert_eq!(&bytes[..8], b"NULLRAS\n");
    let mut layout = Vec::new();
    let mut offset = 8usize;
    while offset + FRAME_HEADER <= bytes.len() {
        if &bytes[offset..offset + 4] == b"NRTX" {
            break;
        }
        let kind = bytes[offset];
        let length = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        assert!(
            offset + FRAME_HEADER + length <= bytes.len(),
            "frame overruns archive"
        );
        let span = if kind == 2 {
            let start = u64::from_le_bytes(
                bytes[offset + FRAME_HEADER..offset + FRAME_HEADER + 8]
                    .try_into()
                    .unwrap(),
            );
            let count = u32::from_le_bytes(
                bytes[offset + FRAME_HEADER + 8..offset + FRAME_HEADER + 12]
                    .try_into()
                    .unwrap(),
            );
            Some(RowSpan::counted(start, u64::from(count), offset as u64).unwrap())
        } else {
            None
        };
        layout.push((kind, length, span));
        offset += FRAME_HEADER + length;
    }
    layout
}

#[test]
fn capped_pack_splits_groups_and_all_read_paths_return_same_rows() {
    let (text, expected) = alternating_record(36, 100);
    let source = text.into_bytes();

    let default_bytes = pack_table(
        std::io::Cursor::new(source.clone()),
        Vec::new(),
        Limits::default(),
        true,
    )
    .unwrap();
    let capped = Limits {
        frame_bytes: 256,
        ..Limits::default()
    };
    let split_bytes = pack_table(
        std::io::Cursor::new(source),
        Vec::new(),
        capped.clone(),
        true,
    )
    .unwrap();

    // The cap really forces more than one group, and every group payload is
    // within the receiver's payload limit.
    let layout = frame_layout(&split_bytes);
    let group_frames: Vec<_> = layout.iter().filter(|(kind, _, _)| *kind == 2).collect();
    assert!(
        group_frames.len() >= 2,
        "expected splitting, got {layout:?}"
    );
    for (_, payload, span) in &group_frames {
        assert!(
            *payload <= capped.frame_bytes,
            "group payload {payload} exceeds cap"
        );
        let span = span.unwrap();
        assert!(span.count() > 0);
    }

    // The index enumerates every split group, stays ordered and tiles the
    // original record's absolute row interval exactly.
    let reader = SeekReader::open(
        std::io::Cursor::new(&split_bytes),
        Options::default(),
        IndexMode::Required,
    )
    .unwrap();
    let entries = reader.index().entries();
    assert_eq!(entries.len(), group_frames.len());
    for entry in entries {
        let payload = entry.origin.span() as usize - FRAME_HEADER;
        assert!(payload <= capped.frame_bytes);
    }
    assert_eq!(entries.first().unwrap().rows.start(), 100);
    assert_eq!(entries.last().unwrap().rows.end(), 136);
    for pair in entries.windows(2) {
        assert_eq!(
            pair[0].rows.end(),
            pair[1].rows.start(),
            "split groups must tile"
        );
        assert_eq!(
            pair[0].origin.end, pair[1].origin.offset,
            "frames must be contiguous"
        );
    }

    // Reopening with the required index, rebuilding, and sequential streaming
    // all reproduce the source tri-state grid; the default-cap archive agrees.
    let via_seek = seek_rows(&split_bytes, Options::default(), IndexMode::Required);
    assert_grid(&via_seek, &expected);
    let via_rebuild = seek_rows(&split_bytes, Options::default(), IndexMode::Rebuild);
    assert_grid(&via_rebuild, &expected);
    let via_stream = stream_rows(&split_bytes, Options::default());
    assert_grid(&via_stream, &expected);
    let via_default = stream_rows(&default_bytes, Options::default());
    let expected_wide: Vec<(u64, Vec<Cell>)> = expected
        .iter()
        .map(|(row, cells)| (*row, cells.to_vec()))
        .collect();
    assert_eq!(via_seek, expected_wide);
    assert_eq!(via_stream, via_default);

    // A receiver configured with the same small payload cap can still read
    // the archive through both access modes.
    let tight_options = Options {
        limits: capped.clone(),
        ..Options::default()
    };
    assert_grid(&stream_rows(&split_bytes, tight_options.clone()), &expected);
    assert_grid(
        &seek_rows(&split_bytes, tight_options, IndexMode::Required),
        &expected,
    );

    // Every one-byte cut feed of the split archive yields the same events as
    // a single push (the incremental framer crosses the new boundaries).
    let (whole, fault) = push_events(&split_bytes, &[], Options::default());
    assert_eq!(fault, None);
    for at in 0..=split_bytes.len() {
        let (cut, fault) = push_events(&split_bytes, &[at], Options::default());
        assert_eq!(fault, None, "cut {at}");
        assert_eq!(cut.len(), whole.len(), "event count at cut {at}");
        assert_eq!(event_rows(&cut), event_rows(&whole), "rows at cut {at}");
    }
    let all_cuts: Vec<usize> = (1..split_bytes.len()).collect();
    let (every_cut, fault) = push_events(&split_bytes, &all_cuts, Options::default());
    assert_eq!(fault, None);
    assert_eq!(event_rows(&every_cut), event_rows(&whole));
}

#[test]
fn indexed_range_reads_across_split_boundaries_keep_absolute_rows() {
    let (text, expected) = alternating_record(36, 100);
    let bytes = pack_table(
        std::io::Cursor::new(text.into_bytes()),
        Vec::new(),
        Limits {
            frame_bytes: 256,
            ..Limits::default()
        },
        true,
    )
    .unwrap();

    let ranges = [
        (100u64, 136u64),
        (100, 101),
        (105, 110),
        (131, 133), // straddles the observed 132 boundary
        (132, 136),
        (128, 136),
        (120, 140), // extends past the record end
        (100, 100), // empty-ish half-open: no rows
    ];
    for (start, end) in ranges {
        let span = RowSpan::new(start, end).unwrap();
        let options = Options {
            query: Query {
                range: Some(span),
                columns: None,
            },
            ..Options::default()
        };
        let seek = seek_rows(&bytes, options.clone(), IndexMode::Required);
        let stream = stream_rows(&bytes, options);
        assert_eq!(seek, stream, "seek/stream disagree for range {start}:{end}");
        let wanted: Vec<(u64, Vec<Cell>)> = expected
            .iter()
            .filter(|(row, _)| span.contains(*row))
            .map(|(row, cells)| (*row, cells.to_vec()))
            .collect();
        assert_eq!(seek, wanted, "range {start}:{end}");
    }
}

#[test]
fn tight_splits_do_not_cross_delta_chains_or_change_extreme_values() {
    let rows = 12usize;
    let start = 0u64;
    let values = [
        Cell::Value(0),
        Cell::Null,
        Cell::Value(i64::MAX),
        Cell::Null,
        Cell::Value(i64::MIN),
        Cell::Null,
        Cell::Value(0),
        Cell::Null,
        Cell::Value(i64::MAX),
        Cell::Null,
        Cell::Value(-1),
        Cell::Null,
    ];
    let text = record_with_values(rows, start, &values);
    let cap = 48usize; // one extreme row encodes to exactly 48 payload bytes; two rows exceed it
    let bytes = pack_table(
        std::io::Cursor::new(text.into_bytes()),
        Vec::new(),
        Limits {
            frame_bytes: cap,
            ..Limits::default()
        },
        false,
    )
    .unwrap();

    let layout = frame_layout(&bytes);
    let groups: Vec<_> = layout.iter().filter(|(kind, _, _)| *kind == 2).collect();
    assert!(
        groups.len() >= 7,
        "expected tight splitting, got {groups:?}"
    );
    for (_, payload, _) in &groups {
        assert!(*payload <= cap);
    }
    // The extreme-value rows (indices 2, 4, 8) each land in a singleton
    // group whose delta chain starts from that absolute value.
    let spans: Vec<RowSpan> = groups.iter().map(|(_, _, span)| span.unwrap()).collect();
    for extreme in [2u64, 4, 8] {
        assert!(
            spans
                .iter()
                .any(|span| span.start() == extreme && span.end() == extreme + 1),
            "extreme row {extreme} must be its own group: {spans:?}"
        );
    }

    let expected: Vec<(u64, Vec<Cell>)> = values
        .iter()
        .enumerate()
        .map(|(i, cell)| (start + i as u64, vec![*cell]))
        .collect();
    let via_stream = stream_rows(&bytes, Options::default());
    assert_eq!(via_stream, expected);
    let via_rebuild = seek_rows(&bytes, Options::default(), IndexMode::Rebuild);
    assert_eq!(via_rebuild, expected);
    let tight = Options {
        limits: Limits {
            frame_bytes: cap,
            ..Limits::default()
        },
        ..Options::default()
    };
    assert_eq!(stream_rows(&bytes, tight), expected);
}

#[test]
fn single_row_that_does_not_fit_reports_absolute_row_and_returns_no_archive() {
    // Rows 10 and 11 are explicit nulls: a merged two-null group is 38 bytes.
    // Row 12 is value 0: its one-row group is 39 bytes, so a 38-byte cap
    // rejects exactly absolute row 12.
    let text = "NRINPUT\t2\t1\nC\t1\ts\nG\t10\t4\nD\t10\t~\nD\t11\t~\nD\t12\t0\nD\t13\t~\n";
    let limits = Limits {
        frame_bytes: 38,
        ..Limits::default()
    };
    let error = pack_table(text.as_bytes(), Vec::new(), limits, true).unwrap_err();
    assert_eq!(error.code, Code::Limit);
    assert_eq!(
        error.offset, 12,
        "fault must anchor the absolute row: {error}"
    );
    assert!(
        error.detail.contains("12"),
        "detail must name the row: {error}"
    );
    assert!(
        error.detail.contains("38"),
        "detail must name the cap: {error}"
    );

    // A cap below the 20-byte group prefix fails on the very first row.
    let text = "NRINPUT\t2\t1\nC\t1\ts\nG\t77\t3\nD\t77\t1\nD\t78\t~\nD\t79\t2\n";
    let error = pack_table(
        text.as_bytes(),
        Vec::new(),
        Limits {
            frame_bytes: 8,
            ..Limits::default()
        },
        false,
    )
    .unwrap_err();
    assert_eq!(error.code, Code::Limit);
    assert_eq!(error.offset, 77);
    assert!(error.detail.contains("77"));

    // Non-frame quotas keep their own meaning and offsets.
    let text = "NRINPUT\t2\t1\nC\t1\ts\nG\t0\t1\nD\t0\t1\n";
    let error = pack_table(
        text.as_bytes(),
        Vec::new(),
        Limits {
            group_rows: 0,
            ..Limits::default()
        },
        false,
    )
    .unwrap_err();
    assert_eq!(error.code, Code::Limit);
    assert!(!error.detail.contains("frame payload"));
}

#[test]
fn cli_pack_splits_and_failure_publishes_no_file() {
    let temp = TempDir::new("cli-split");
    let (text, expected) = alternating_record(36, 100);
    let input = temp.join("alternating.tsv");
    fs::write(&input, text).unwrap();
    let archive = temp.join("alternating.nr");

    let bin = env!("CARGO_BIN_EXE_nullraster");

    // Successful bounded pack through the real CLI publication path.
    let status = Command::new(bin)
        .args(["pack", "--max-frame", "256"])
        .arg(&input)
        .arg(&archive)
        .status()
        .unwrap();
    assert!(status.success(), "bounded pack CLI failed");
    assert!(archive.exists(), "CLI must publish the archive");

    let exported = temp.join("export.tsv");
    let status = Command::new(bin)
        .args(["export", "--stream", "--chunk", "7"])
        .arg(&archive)
        .arg(&exported)
        .status()
        .unwrap();
    assert!(status.success(), "CLI stream export failed");
    let export_text = fs::read_to_string(&exported).unwrap();
    let data_rows: Vec<&str> = export_text
        .lines()
        .filter(|line| line.starts_with("D\t"))
        .collect();
    assert_eq!(data_rows.len(), expected.len());
    for (line, (row, cells)) in data_rows.iter().zip(expected.iter()) {
        let fields: Vec<&str> = line.split('\t').collect();
        assert_eq!(fields[1].parse::<u64>().unwrap(), *row);
        for (slot, cell) in fields[2..].iter().zip(cells.iter()) {
            match cell {
                Cell::Absent => assert_eq!(*slot, "-"),
                Cell::Null => assert_eq!(*slot, "~"),
                Cell::Value(value) => assert_eq!(*slot, &value.to_string()),
            }
        }
    }

    // The single-row overflow case must fail, name the absolute row on stderr,
    // and leave no published archive at the destination path.
    let bad_input = temp.join("rowfail.tsv");
    fs::write(
        &bad_input,
        "NRINPUT\t2\t1\nC\t1\ts\nG\t10\t4\nD\t10\t~\nD\t11\t~\nD\t12\t0\nD\t13\t~\n",
    )
    .unwrap();
    let bad_archive = temp.join("rowfail.nr");
    let output = Command::new(bin)
        .args(["pack", "--max-frame", "38"])
        .arg(&bad_input)
        .arg(&bad_archive)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.lines().any(|line| line.starts_with("limit@12 ")),
        "stderr: {stderr}"
    );
    assert!(
        stderr.contains("absolute row 12"),
        "stderr must name the row: {stderr}"
    );
    assert!(
        !bad_archive.exists(),
        "a failed pack must not publish a half archive"
    );
}

#[test]
fn sparse_capped_pack_splits_at_clipped_segments_and_matches_dense_rows() {
    let values = [
        Cell::Value(0),
        Cell::Null,
        Cell::Value(i64::MAX),
        Cell::Null,
        Cell::Value(i64::MIN),
        Cell::Null,
        Cell::Value(0),
        Cell::Null,
        Cell::Value(i64::MAX),
        Cell::Null,
        Cell::Value(-1),
        Cell::Null,
    ];
    let mut sparse = String::from("NRSPARSE\t2\t1\nC\t1\tsignal\nG\t0\t12\t1\nC\t1\t1\t12\n");
    for (i, cell) in values.iter().enumerate() {
        let kind = match cell {
            Cell::Null => "~".to_owned(),
            Cell::Value(value) => value.to_string(),
            Cell::Absent => unreachable!("fixture has no absent positions"),
        };
        sparse.push_str(&format!("S\t{i}\t{}\t{kind}\n", i + 1));
    }

    let cap = 48usize;
    let bytes = pack_sparse(
        sparse.as_bytes(),
        Vec::new(),
        Limits {
            frame_bytes: cap,
            ..Limits::default()
        },
        false,
    )
    .unwrap();

    let layout = frame_layout(&bytes);
    let groups: Vec<_> = layout.iter().filter(|(kind, _, _)| *kind == 2).collect();
    assert!(
        groups.len() >= 7,
        "expected sparse splitting, got {groups:?}"
    );
    for (_, payload, _) in &groups {
        assert!(*payload <= cap);
    }
    let spans: Vec<RowSpan> = groups.iter().map(|(_, _, span)| span.unwrap()).collect();
    for extreme in [2u64, 4, 8] {
        assert!(spans
            .iter()
            .any(|span| span.start() == extreme && span.end() == extreme + 1));
    }

    let expected: Vec<(u64, Vec<Cell>)> = values
        .iter()
        .enumerate()
        .map(|(i, cell)| (i as u64, vec![*cell]))
        .collect();
    assert_eq!(stream_rows(&bytes, Options::default()), expected);
    assert_eq!(
        seek_rows(&bytes, Options::default(), IndexMode::Rebuild),
        expected
    );

    // The equivalent dense record, packed without a tight cap, decodes to the
    // same logical rows as the split sparse archive.
    let dense = record_with_values(12, 0, &values);
    let dense_bytes = pack_table(dense.as_bytes(), Vec::new(), Limits::default(), true).unwrap();
    assert_eq!(stream_rows(&dense_bytes, Options::default()), expected);

    // A sparse row that cannot stand alone is reported at its absolute row.
    let impossible = "NRSPARSE\t2\t1\nC\t1\ts\nG\t5\t7\t1\nC\t1\t1\t2\nS\t5\t6\t9223372036854775807\nS\t6\t7\t~\n";
    let error = pack_sparse(
        impossible.as_bytes(),
        Vec::new(),
        Limits {
            frame_bytes: 8,
            ..Limits::default()
        },
        false,
    )
    .unwrap_err();
    assert_eq!(error.code, Code::Limit);
    assert_eq!(error.offset, 5);
    assert!(error.detail.contains("absolute row 5"));
}
