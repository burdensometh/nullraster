use std::collections::BTreeMap;
use std::io::{Cursor, Write};
use std::process::{Command, Stdio};

use nullraster::archive::{Damage, IndexMode, Options};
use nullraster::delivery::{export_seek, export_stream, pack_table, ExchangeReader, Summary};
use nullraster::meter::Limits;
use nullraster::rows::{Cell, Condition, Event, Filter, RowSpan, GROUP_PREFIX};
use nullraster::wire::{crc32, Code, FRAME_HEADER};

const TABLE: &[u8] = include_bytes!("../samples/telemetry.tsv");

/// Three small groups with a natural gap between them, used to prove that
/// valid rows on both sides of a damaged group are still filtered.
const THREE_GROUPS: &[u8] = b"NRINPUT\t1\t2\n\
C\t1\tsignal\n\
C\t2\tflag\n\
G\t0\t2\n\
D\t0\t10\t~\n\
D\t1\t20\t0\n\
G\t10\t2\n\
D\t10\t5\t~\n\
D\t11\t30\t1\n\
G\t20\t2\n\
D\t20\t100\t~\n\
D\t21\t200\t2\n\
";

fn pack(table: &[u8], indexed: bool) -> Vec<u8> {
    pack_table(table, Vec::new(), Limits::default(), indexed).unwrap()
}

fn filtered_export(
    bytes: &[u8],
    query: nullraster::rows::Query,
    damage: Damage,
    stream: bool,
) -> Vec<u8> {
    let options = Options {
        query,
        damage,
        ..Options::default()
    };
    let mut output = Vec::new();
    if stream {
        export_stream(Cursor::new(bytes), &mut output, options, 1).unwrap();
    } else {
        export_seek(
            Cursor::new(bytes),
            &mut output,
            options,
            IndexMode::Required,
        )
        .unwrap();
    }
    output
}

#[derive(Debug, Default)]
struct View {
    delivered: BTreeMap<u64, Vec<Cell>>,
    excluded: Vec<u64>,
    gaps: Vec<RowSpan>,
    summary: Option<Summary>,
}

fn parse_view(bytes: &[u8]) -> View {
    let mut reader = ExchangeReader::new(Cursor::new(bytes), Limits::default()).unwrap();
    let mut view = View::default();
    while let Some(event) = reader.next_event().unwrap() {
        match event {
            Event::Data(batch) => {
                for (number, cells) in batch.rows() {
                    view.delivered.insert(number, cells.to_vec());
                }
            }
            Event::Filtered(batch) => {
                for (number, row) in batch.rows() {
                    match row {
                        Some(cells) => {
                            view.delivered.insert(number, cells.to_vec());
                        }
                        None => view.excluded.push(number),
                    }
                }
            }
            Event::Gap(gap) => view.gaps.push(gap.span),
        }
    }
    view.summary = Some(reader.finish().unwrap());
    view
}

fn filter_on(condition: Condition, combine: nullraster::rows::Combine) -> Filter {
    Filter::new(vec![condition], combine)
}

#[test]
fn filter_uses_unexported_column_and_keeps_row_numbers_and_order() {
    let archive = pack(TABLE, true);
    // Project only column 7 (signal); filter on column 2 (baseline), which is
    // not in --columns. Column 2 is explicit null at rows 10 and 21.
    let query = nullraster::rows::Query {
        range: None,
        columns: Some(vec![7]),
        filter: Some(filter_on(Condition::explicit_null(2), Default::default())),
    };
    let exchange = filtered_export(&archive, query.clone(), Damage::Stop, false);
    let text = String::from_utf8(exchange.clone()).unwrap();

    assert!(
        text.lines().any(|line| line == "P\t7\tsignal"),
        "result column advertised: {text}"
    );
    assert!(
        !text.lines().any(|line| line.starts_with("P\t2\t")),
        "filter column must not be projected"
    );
    assert!(
        text.lines().any(|line| line == "F\tand\t2~"),
        "filter descriptor: {text}"
    );
    let data_lines: Vec<_> = text
        .lines()
        .filter(|line| line.starts_with("D\t"))
        .collect();
    assert_eq!(data_lines, vec!["D\t10\t100000", "D\t21\t-5"]);
    let x_lines: Vec<_> = text
        .lines()
        .filter(|line| line.starts_with("X\t"))
        .collect();
    assert_eq!(x_lines, vec!["X\t11", "X\t12", "X\t20", "X\t22"]);
    assert!(text.lines().any(|line| line.starts_with("E\t2\t2\t0\t4\t")));

    let view = parse_view(&exchange);
    assert_eq!(
        view.delivered.keys().copied().collect::<Vec<_>>(),
        vec![10, 21]
    );
    assert_eq!(
        view.delivered.values().next().unwrap(),
        &vec![Cell::Value(100000)]
    );
    assert_eq!(view.excluded, vec![11, 12, 20, 22]);
    assert!(view.gaps.is_empty());
    let summary = view.summary.unwrap();
    assert_eq!(
        (summary.events, summary.rows, summary.lost, summary.excluded),
        (2, 2, 0, 4)
    );
    assert_eq!(summary.columns.len(), 1);
    assert_eq!(summary.columns[0].values, 2);

    // Streaming with one-byte chunks must produce the same exchange bytes.
    let streamed = filtered_export(&archive, query, Damage::Stop, true);
    assert_eq!(streamed, exchange);
    assert_eq!(parse_view(&streamed).summary.unwrap(), summary);
}

#[test]
fn all_three_predicate_kinds_and_and_or_combinations_classify_rows() {
    let archive = pack(TABLE, true);
    let cases: Vec<(Filter, Vec<u64>, Vec<u64>)> = vec![
        // Strict greater-than against decoded (scale-applied) values.
        (
            Filter::intersection(vec![Condition::greater(7, 100000)]),
            vec![12],
            vec![10, 11, 20, 21, 22],
        ),
        // AND across columns: row 10 has signal 100000 (>0) and baseline ~.
        (
            Filter::intersection(vec![Condition::greater(7, 0), Condition::explicit_null(2)]),
            vec![10],
            vec![11, 12, 20, 21, 22],
        ),
        // OR: row 12 via threshold, rows 10 and 21 via explicit null baseline.
        (
            Filter::union(vec![
                Condition::greater(7, 100000),
                Condition::explicit_null(2),
            ]),
            vec![10, 12, 21],
            vec![11, 20, 22],
        ),
        // Explicit null on signal: rows 11 and 22 carry `~`.
        (
            Filter::intersection(vec![Condition::explicit_null(7)]),
            vec![11, 22],
            vec![10, 12, 20, 21],
        ),
        // Absent on signal: only row 20 has `-` for column 7.
        (
            Filter::intersection(vec![Condition::absent(7)]),
            vec![20],
            vec![10, 11, 12, 21, 22],
        ),
        // Absent on the never-stored-measurement column 19: every row passes.
        (
            Filter::intersection(vec![Condition::absent(19)]),
            vec![10, 11, 12, 20, 21, 22],
            vec![],
        ),
        // Negative threshold compares signed decoded values.
        (
            Filter::intersection(vec![Condition::greater(7, -6)]),
            vec![10, 12, 21],
            vec![11, 20, 22],
        ),
    ];
    for (filter, expected_delivered, expected_excluded) in cases {
        let query = nullraster::rows::Query {
            range: None,
            columns: Some(vec![7]),
            filter: Some(filter),
        };
        let exchange = filtered_export(&archive, query, Damage::Stop, false);
        let view = parse_view(&exchange);
        assert_eq!(
            view.delivered.keys().copied().collect::<Vec<_>>(),
            expected_delivered,
            "delivered mismatch"
        );
        assert_eq!(view.excluded, expected_excluded, "excluded mismatch");
        let summary = view.summary.unwrap();
        assert_eq!(summary.rows as usize, expected_delivered.len());
        assert_eq!(summary.excluded as usize, expected_excluded.len());
        assert_eq!(summary.lost, 0);
    }
}

#[test]
fn filter_column_appears_in_output_only_when_requested_with_requested_order() {
    let archive = pack(TABLE, true);
    let filter = Some(Filter::intersection(vec![Condition::greater(7, 0)]));

    // Filter column 7 is not projected: output carries only column 2 in its
    // requested order, and the filter predicate still evaluated column 7.
    let only_baseline = filtered_export(
        &archive,
        nullraster::rows::Query {
            range: None,
            columns: Some(vec![2]),
            filter: filter.clone(),
        },
        Damage::Stop,
        false,
    );
    let text = String::from_utf8(only_baseline).unwrap();
    assert!(text.lines().any(|line| line == "P\t2\tbaseline"));
    assert!(!text.lines().any(|line| line.starts_with("P\t7\t")));
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("D\t"))
            .collect::<Vec<_>>(),
        vec!["D\t10\t~", "D\t12\t0"],
    );

    // Requesting the filter column too appends it in the requested slot order.
    let both = filtered_export(
        &archive,
        nullraster::rows::Query {
            range: None,
            columns: Some(vec![2, 7]),
            filter: filter.clone(),
        },
        Damage::Stop,
        false,
    );
    let text = String::from_utf8(both).unwrap();
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("D\t"))
            .collect::<Vec<_>>(),
        vec!["D\t10\t~\t100000", "D\t12\t0\t100002"],
    );

    // Repeated projection IDs keep the requested repetition and equal cells.
    let repeated = filtered_export(
        &archive,
        nullraster::rows::Query {
            range: None,
            columns: Some(vec![7, 7]),
            filter: Some(Filter::intersection(vec![Condition::explicit_null(2)])),
        },
        Damage::Stop,
        false,
    );
    let text = String::from_utf8(repeated.clone()).unwrap();
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("D\t"))
            .collect::<Vec<_>>(),
        vec!["D\t10\t100000\t100000", "D\t21\t-5\t-5"],
    );
    parse_view(&repeated).summary.unwrap();
}

#[test]
fn range_window_filters_only_window_rows_and_keeps_absolute_numbers() {
    let archive = pack(TABLE, true);
    let query = nullraster::rows::Query {
        range: Some(RowSpan::new(11, 22).unwrap()),
        columns: Some(vec![7, 2, 7]),
        filter: Some(Filter::intersection(vec![Condition::greater(7, 0)])),
    };
    let exchange = filtered_export(&archive, query, Damage::Stop, false);
    let text = String::from_utf8(exchange.clone()).unwrap();
    // Window [11,22) covers rows 11,12 in group one and 20,21 in group two.
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("D\t") || l.starts_with("X\t"))
            .collect::<Vec<_>>(),
        vec!["X\t11", "D\t12\t100002\t0\t100002", "X\t20", "X\t21"]
    );
    let view = parse_view(&exchange);
    assert_eq!(view.delivered.keys().copied().collect::<Vec<_>>(), vec![12]);
    assert_eq!(
        view.delivered.get(&12).unwrap(),
        &vec![Cell::Value(100002), Cell::Value(0), Cell::Value(100002)]
    );
}

fn frame_offsets(bytes: &[u8]) -> Vec<(u8, u64)> {
    let mut offset = 8usize;
    let mut frames = Vec::new();
    while offset + FRAME_HEADER <= bytes.len() {
        let kind = bytes[offset];
        let length = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        frames.push((kind, offset as u64));
        offset += FRAME_HEADER + length;
    }
    frames
}

fn resign_group(bytes: &mut [u8], offset: usize) {
    let length = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
    let start = offset + FRAME_HEADER;
    let crc = crc32(&bytes[start..start + length]);
    bytes[offset + 8..offset + 12].copy_from_slice(&crc.to_le_bytes());
    let crc = crc32(&bytes[offset..offset + 12]);
    bytes[offset + 12..start].copy_from_slice(&crc.to_le_bytes());
}

fn corrupt_middle_group(bytes: &mut Vec<u8>) -> u64 {
    let groups: Vec<u64> = frame_offsets(bytes)
        .into_iter()
        .filter(|(kind, _)| *kind == 2)
        .map(|(_, offset)| offset)
        .collect();
    assert_eq!(groups.len(), 3);
    let group = groups[1] as usize;
    // Zero the first run-length byte of the first stored column's state
    // section (frame header + group prefix + column header).
    let fault_at = group + FRAME_HEADER + GROUP_PREFIX + 16 + 1;
    bytes[fault_at] = 0;
    resign_group(bytes, group);
    fault_at as u64
}

#[test]
fn valid_rows_before_and_after_a_damaged_group_are_still_filtered() {
    let mut archive = pack(THREE_GROUPS, false);
    let fault_at = corrupt_middle_group(&mut archive);

    let query = nullraster::rows::Query {
        range: None,
        columns: Some(vec![1]),
        filter: Some(Filter::intersection(vec![Condition::greater(1, 15)])),
    };
    let options = Options {
        query: query.clone(),
        damage: Damage::Report,
        ..Options::default()
    };

    let mut seek_output = Vec::new();
    let transfer = export_seek(
        Cursor::new(&archive),
        &mut seek_output,
        options.clone(),
        IndexMode::Rebuild,
    )
    .unwrap();
    assert_eq!(transfer.exchange.lost, 2);
    assert_eq!(transfer.exchange.excluded, 1);
    assert_eq!(transfer.exchange.rows, 3);

    let mut stream_output = Vec::new();
    export_stream(Cursor::new(&archive), &mut stream_output, options, 1).unwrap();
    assert_eq!(
        seek_output, stream_output,
        "seek and stream exchanges must match"
    );

    let text = String::from_utf8(seek_output.clone()).unwrap();
    // Row dispositions around the single damaged middle group, in stream order.
    let row_records: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("D\t") || line.starts_with("X\t"))
        .collect();
    assert_eq!(
        row_records,
        vec!["X\t0", "D\t1\t20", "D\t20\t100", "D\t21\t200"],
        "row records around damage: {row_records:?}"
    );
    let gap_line = text.lines().find(|line| line.starts_with("G\t")).unwrap();
    let gap_fields: Vec<&str> = gap_line.split('\t').collect();
    assert_eq!(gap_fields[1], "10");
    assert_eq!(gap_fields[2], "12");
    assert_eq!(gap_fields[6], "run");
    assert_eq!(gap_fields[7], fault_at.to_string());

    let view = parse_view(&seek_output);
    assert_eq!(
        view.delivered.keys().copied().collect::<Vec<_>>(),
        vec![1, 20, 21]
    );
    assert_eq!(view.excluded, vec![0]);
    assert_eq!(view.gaps, vec![RowSpan::new(10, 12).unwrap()]);
    let summary = view.summary.unwrap();
    assert_eq!((summary.rows, summary.excluded, summary.lost), (3, 1, 2));
}

#[test]
fn tampering_with_filter_descriptor_or_excluded_rows_breaks_verification() {
    let archive = pack(TABLE, true);
    let query = nullraster::rows::Query {
        range: None,
        columns: Some(vec![7]),
        filter: Some(Filter::intersection(vec![Condition::greater(7, 100000)])),
    };
    let exchange = filtered_export(&archive, query, Damage::Stop, false);

    let mut tampered_filter = exchange.clone();
    let text = String::from_utf8(tampered_filter.clone())
        .unwrap()
        .replace("7>100000", "7>99999");
    tampered_filter = text.into_bytes();
    let fault = ExchangeReader::new(Cursor::new(&tampered_filter), Limits::default())
        .unwrap()
        .finish()
        .unwrap_err();
    assert_eq!(fault.code, Code::Export);

    let tampered_x = exchange.clone();
    let text = String::from_utf8(tampered_x)
        .unwrap()
        .replace("X\t22", "X\t23");
    let fault = ExchangeReader::new(Cursor::new(text.into_bytes()), Limits::default())
        .unwrap()
        .finish()
        .unwrap_err();
    assert!(matches!(fault.code, Code::Interval | Code::Export));
}

#[test]
fn cli_accepts_filter_flags_over_stdin_and_produces_verifiable_exchange() {
    let archive = pack(TABLE, true);
    let mut child = Command::new(env!("CARGO_BIN_EXE_nullraster"))
        .args([
            "export",
            "--stream",
            "--chunk",
            "3",
            "--columns",
            "7",
            "--filter",
            "7>100000,2~",
            "--filter-mode",
            "or",
            "-",
            "-",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(&archive).unwrap();
    drop(child.stdin.take());
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "cli failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = output.stdout;
    let text = String::from_utf8_lossy(&stdout);
    assert!(text.contains("F\tor\t7>100000,2~"));
    assert_eq!(
        text.lines()
            .filter(|l| l.starts_with("D\t"))
            .collect::<Vec<_>>(),
        vec!["D\t10\t100000", "D\t12\t100002", "D\t21\t-5"]
    );
    let view = parse_view(&stdout);
    assert_eq!(view.summary.unwrap().excluded, 3);

    // Usage errors exit with status 2 and name the flag problem.
    let bad = Command::new(env!("CARGO_BIN_EXE_nullraster"))
        .args(["export", "--filter", "bogus", "-", "-"])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(stderr.contains("invalid --filter"));
}
