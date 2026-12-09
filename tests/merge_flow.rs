use std::fs;
use std::io::Cursor;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use nullraster::archive::{
    merge_shards, read_provenance, write_provenance_table, MergeError, MergeOptions, MergeSource,
    SeekReader,
};
use nullraster::delivery::{export_seek, pack_sparse, pack_table, ExchangeReader};
use nullraster::meter::Limits;
use nullraster::rows::{Cell, Event, RowSpan};
use nullraster::wire::{Code, FRAME_HEADER};

fn pack_tsv(text: &str) -> Vec<u8> {
    pack_table(
        Cursor::new(text.as_bytes()),
        Vec::new(),
        Limits::default(),
        true,
    )
    .expect("pack table")
}

fn pack_sparse_tsv(text: &str) -> Vec<u8> {
    pack_sparse(
        Cursor::new(text.as_bytes()),
        Vec::new(),
        Limits::default(),
        true,
    )
    .expect("pack sparse table")
}

const SHARD_A: &str = "\
NRINPUT\t2\t3
C\t7\tsignal
C\t2\tbaseline
C\t19\tunused
G\t10\t3
D\t10\t100000\t~\t-
D\t11\t~\t-\t-
D\t12\t100002\t0\t-
";

// Same id/name mapping, deliberately different schema (and row) order.
const SHARD_B_REORDERED: &str = "\
NRINPUT\t2\t3
C\t2\tbaseline
C\t7\tsignal
C\t19\tunused
G\t20\t3
D\t20\t4\t-\t-
D\t21\t~\t-5\t-
D\t22\t-\t~\t-
";

const EXPECTED_CANONICAL: &[(u64, [Cell; 3])] = &[
    (10, [Cell::Value(100000), Cell::Null, Cell::Absent]),
    (11, [Cell::Null, Cell::Absent, Cell::Absent]),
    (12, [Cell::Value(100002), Cell::Value(0), Cell::Absent]),
    (20, [Cell::Absent, Cell::Value(4), Cell::Absent]),
    (21, [Cell::Value(-5), Cell::Null, Cell::Absent]),
    (22, [Cell::Null, Cell::Absent, Cell::Absent]),
];

fn merged_rows(bytes: &[u8]) -> Vec<(u64, Vec<Cell>, Vec<u16>)> {
    let mut reader = SeekReader::open(
        Cursor::new(bytes.to_vec()),
        nullraster::archive::Options::default(),
        nullraster::archive::IndexMode::Required,
    )
    .expect("open merged archive");
    let mut out = Vec::new();
    while let Some(event) = reader.next_event().expect("read merged event") {
        let Event::Data(batch) = event else {
            panic!("unexpected gap")
        };
        for row in batch.span().start()..batch.span().end() {
            out.push((
                row,
                batch.row(row).unwrap().to_vec(),
                batch.columns().to_vec(),
            ));
        }
    }
    out
}

#[test]
fn merge_reorders_columns_and_preserves_states_and_lineage() {
    let a = pack_tsv(SHARD_A);
    let b = pack_tsv(SHARD_B_REORDERED);

    // Original first-group byte positions in each source.
    let index_a = SeekReader::open(
        Cursor::new(a.clone()),
        nullraster::archive::Options::default(),
        nullraster::archive::IndexMode::Rebuild,
    )
    .unwrap();
    let index_b = SeekReader::open(
        Cursor::new(b.clone()),
        nullraster::archive::Options::default(),
        nullraster::archive::IndexMode::Rebuild,
    )
    .unwrap();
    let origin_a = index_a.index().entries()[0].origin;
    let origin_b = index_b.index().entries()[0].origin;

    let mut output = Vec::new();
    let report = merge_shards(
        vec![
            MergeSource::new("shard-a.nr", Cursor::new(a)),
            MergeSource::new("shard-b.nr", Cursor::new(b)),
        ],
        &mut output,
        MergeOptions::default(),
    )
    .expect("merge succeeds");

    // Logical rows in canonical (first shard) column order.
    let rows = merged_rows(&output);
    assert_eq!(rows.len(), 6);
    for ((row, cells, columns), (expected_row, expected)) in rows.iter().zip(EXPECTED_CANONICAL) {
        assert_eq!(*row, *expected_row);
        assert_eq!(columns, &[7u16, 2, 19]);
        assert_eq!(cells.as_slice(), expected);
    }

    // Catalog survives inside the archive and matches the returned report.
    let catalog = read_provenance(&mut Cursor::new(output.clone()), &Limits::default())
        .expect("scan provenance")
        .expect("provenance frame present");
    assert_eq!(catalog, report.catalog);
    assert_eq!(catalog.sources.len(), 2);
    assert_eq!(catalog.sources[0].name, "shard-a.nr");
    assert_eq!(
        catalog.sources[0]
            .columns
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![7, 2, 19]
    );
    assert_eq!(
        catalog.sources[1]
            .columns
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![2, 7, 19]
    );
    assert_eq!(catalog.sources[1].columns[0].name, "baseline");

    assert_eq!(catalog.records.len(), 2);
    let first = &catalog.records[0];
    assert_eq!(first.source, 0);
    assert_eq!(first.source_rows, RowSpan::new(10, 13).unwrap());
    assert_eq!(first.source_origin, origin_a);
    assert_eq!(first.merged_rows, RowSpan::new(10, 13).unwrap());
    let second = &catalog.records[1];
    assert_eq!(second.source, 1);
    assert_eq!(second.source_rows, RowSpan::new(20, 23).unwrap());
    assert_eq!(second.source_origin, origin_b);
    assert_eq!(second.merged_rows, RowSpan::new(20, 23).unwrap());
    // Merged frames are physically contiguous and distinct from sources.
    assert_eq!(first.merged_origin.end, second.merged_origin.offset);

    // The lineage table is renderable and carries source paths + offsets.
    let mut table = Vec::new();
    write_provenance_table(&mut table, &catalog).unwrap();
    let text = String::from_utf8(table).unwrap();
    assert!(text.contains("shard-a.nr"));
    assert!(text.contains("shard-b.nr"));
    assert!(text.contains(&format!("\t{}\t{}\t", origin_a.offset, origin_a.end)));

    // The merged archive is a fully valid exchange source.
    let mut exchange = Vec::new();
    let transfer = export_seek(
        Cursor::new(output.clone()),
        &mut exchange,
        nullraster::archive::Options::default(),
        nullraster::archive::IndexMode::Required,
    )
    .unwrap();
    assert_eq!(transfer.exchange.rows, 6);
    let verified = ExchangeReader::new(Cursor::new(exchange), Limits::default())
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(verified.rows, 6);
}

#[test]
fn merge_sorts_by_absolute_row_when_arguments_are_reversed() {
    let low = pack_tsv(SHARD_A); // rows 10..13, order 7,2,19
    let high = pack_tsv(SHARD_B_REORDERED); // rows 20..23, order 2,7,19

    let mut buf = Vec::new();
    let report = merge_shards(
        vec![
            MergeSource::new("high.nr", Cursor::new(high)),
            MergeSource::new("low.nr", Cursor::new(low)),
        ],
        &mut buf,
        MergeOptions::default(),
    )
    .unwrap();

    let starts: Vec<u64> = report
        .catalog
        .records
        .iter()
        .map(|r| r.merged_rows.start())
        .collect();
    assert_eq!(starts, vec![10, 20]);
    // Record at row 10 came from argument #1 (low), row 20 from #0 (high).
    assert_eq!(report.catalog.records[0].source, 1);
    assert_eq!(report.catalog.records[1].source, 0);

    let rows = merged_rows(&buf);
    assert_eq!(
        rows.iter().map(|(row, _, _)| *row).collect::<Vec<_>>(),
        (10..13).chain(20..23).collect::<Vec<_>>()
    );
}

#[test]
fn adjacent_and_gapped_ranges_merge_cleanly() {
    let adjacent_a = "\
NRINPUT\t2\t1
C\t1\tx
G\t10\t2
D\t10\t1
D\t11\t2
";
    let adjacent_b = "\
NRINPUT\t2\t1
C\t1\tx
G\t12\t2
D\t12\t3
D\t13\t4
";
    let a = pack_tsv(adjacent_a);
    let b = pack_tsv(adjacent_b);
    let mut out = Vec::new();
    let report = merge_shards(
        vec![
            MergeSource::new("a", Cursor::new(a)),
            MergeSource::new("b", Cursor::new(b)),
        ],
        &mut out,
        MergeOptions::default(),
    )
    .unwrap();
    assert_eq!(report.groups, 2);
    let rows = merged_rows(&out);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[2].0, 12);
}

#[test]
fn overlap_is_rejected_with_both_sources_and_writes_nothing() {
    let overlapping = "\
NRINPUT\t2\t3
C\t7\tsignal
C\t2\tbaseline
C\t19\tunused
G\t11\t3
D\t11\t9\t~\t-
D\t12\t8\t1\t-
D\t13\t7\t2\t-
";
    let a = pack_tsv(SHARD_A); // 10..13
    let c = pack_tsv(overlapping); // 11..14
    let mut out = Vec::new();
    let error = merge_shards(
        vec![
            MergeSource::new("alpha.nr", Cursor::new(a)),
            MergeSource::new("beta.nr", Cursor::new(c)),
        ],
        &mut out,
        MergeOptions::default(),
    )
    .unwrap_err();
    assert!(
        out.is_empty(),
        "rejected merge must not write destination bytes"
    );
    let issues = match error {
        MergeError::Rejected(issues) => issues,
        other => panic!("expected rejection, got {other:?}"),
    };
    let overlap = issues
        .iter()
        .find(|issue| matches!(issue, nullraster::archive::MergeIssue::Overlap { .. }))
        .expect("an overlap issue");
    let text = overlap.render();
    assert!(text.contains("alpha.nr"));
    assert!(text.contains("beta.nr"));
    assert!(text.contains("rows 10:13"));
    assert!(text.contains("rows 11:14"));
    assert!(text.contains("bytes "));
    // Flattened CLI fault carries the same detail and uses operation code.
    let fault = MergeError::Rejected(issues).into_fault();
    assert_eq!(fault.code, Code::Interval);
    assert!(fault.detail.contains("alpha.nr") && fault.detail.contains("beta.nr"));
}

#[test]
fn bad_group_is_reported_with_source_and_original_offset() {
    let mut bad = pack_tsv(SHARD_A);
    let reader = SeekReader::open(
        Cursor::new(bad.clone()),
        nullraster::archive::Options::default(),
        nullraster::archive::IndexMode::Rebuild,
    )
    .unwrap();
    let group_offset = reader.index().entries()[0].origin.offset as usize;
    drop(reader);
    // Flip a payload byte without repairing the CRC.
    let corrupt_at = group_offset + FRAME_HEADER + 24;
    bad[corrupt_at] ^= 0xff;

    let good = pack_tsv(SHARD_B_REORDERED);
    let mut out = Vec::new();
    let error = merge_shards(
        vec![
            MergeSource::new("damaged.nr", Cursor::new(bad)),
            MergeSource::new("good.nr", Cursor::new(good)),
        ],
        &mut out,
        MergeOptions::default(),
    )
    .unwrap_err();
    assert!(out.is_empty());
    let issues = match error {
        MergeError::Rejected(issues) => issues,
        other => panic!("expected rejection, got {other:?}"),
    };
    let fault = issues
        .iter()
        .find_map(|issue| match issue {
            nullraster::archive::MergeIssue::ShardFault { source, fault }
                if source.name == "damaged.nr" =>
            {
                Some(fault.clone())
            }
            _ => None,
        })
        .expect("shard fault for damaged.nr");
    assert_eq!(fault.code, Code::Checksum);
    // Payload CRC faults anchor at the frame's CRC field (offset + 8).
    assert_eq!(fault.offset, group_offset as u64 + 8);
    let rendered = issues[0].render();
    assert!(rendered.contains("damaged.nr"));
    assert!(rendered.contains("checksum@"));
}

#[test]
fn schema_name_and_id_mismatches_are_source_specific() {
    let renamed = "\
NRINPUT\t2\t3
C\t7\tsignal
C\t2\tbaseline-changed
C\t19\tunused
G\t30\t1
D\t30\t1\t2\t-
";
    let a = pack_tsv(SHARD_A);
    let d = pack_tsv(renamed);
    let error = merge_shards(
        vec![
            MergeSource::new("first.nr", Cursor::new(a.clone())),
            MergeSource::new("renamed.nr", Cursor::new(d)),
        ],
        Vec::new(),
        MergeOptions::default(),
    )
    .unwrap_err();
    let issues = match error {
        MergeError::Rejected(issues) => issues,
        other => panic!("{other:?}"),
    };
    assert!(issues.iter().any(|issue| {
        issue.render().contains("renamed.nr")
            && issue.render().contains("column 2")
            && issue.render().contains("baseline-changed")
            && issue.render().contains("baseline")
    }));

    let extra_id = "\
NRINPUT\t2\t3
C\t7\tsignal
C\t2\tbaseline
C\t42\textra
G\t30\t1
D\t30\t1\t2\t9
";
    let e = pack_tsv(extra_id);
    let error = merge_shards(
        vec![
            MergeSource::new("first.nr", Cursor::new(a)),
            MergeSource::new("extra.nr", Cursor::new(e)),
        ],
        Vec::new(),
        MergeOptions::default(),
    )
    .unwrap_err();
    let text = match error {
        MergeError::Rejected(issues) => issues
            .iter()
            .map(|i| i.render())
            .collect::<Vec<_>>()
            .join("\n"),
        other => panic!("{other:?}"),
    };
    assert!(text.contains("extra.nr") && text.contains("column 42"));
}

#[test]
fn version_one_and_version_two_shards_merge_with_extremes() {
    let v1 = "\
NRINPUT\t1\t2
C\t1\treading
C\t3\tbaseline
G\t400\t3
D\t400\t-9223372036854775808\t-
D\t401\t~\t0
D\t402\t9223372036854775807\t~
";
    let v2 = "\
NRINPUT\t2\t2
C\t3\tbaseline
C\t1\treading
G\t500\t2
D\t500\t0\t~
D\t501\t-1\t42
";
    let a = pack_tsv(v1);
    let b = pack_tsv(v2);
    let mut out = Vec::new();
    let report = merge_shards(
        vec![
            MergeSource::new("v1.nr", Cursor::new(a)),
            MergeSource::new("v2.nr", Cursor::new(b)),
        ],
        &mut out,
        MergeOptions::default(),
    )
    .unwrap();
    // Canonical order follows the V1 shard: 1 reading, 3 baseline.
    assert_eq!(report.catalog.sources[0].schema_version, 1);
    let rows = merged_rows(&out);
    let by_row: std::collections::BTreeMap<u64, Vec<Cell>> = rows
        .into_iter()
        .map(|(row, cells, _)| (row, cells))
        .collect();
    assert_eq!(by_row[&400], vec![Cell::Value(i64::MIN), Cell::Absent]);
    assert_eq!(by_row[&401], vec![Cell::Null, Cell::Value(0)]);
    assert_eq!(by_row[&402], vec![Cell::Value(i64::MAX), Cell::Null]);
    // V2 shard order was [3 baseline, 1 reading]; its D cells are in that
    // order, so mapping to canonical [1 reading, 3 baseline] swaps them.
    assert_eq!(by_row[&500], vec![Cell::Null, Cell::Value(0)]);
    assert_eq!(by_row[&501], vec![Cell::Value(42), Cell::Value(-1)]);
}

#[test]
fn sparse_shard_merges_with_dense_reordered_shard() {
    let sparse = "\
NRSPARSE\t2\t3
C\t7\tsignal
C\t2\tbaseline
C\t19\tunused
G\t10\t13\t2
C\t7\t1\t3
S\t10\t11\t100000
S\t11\t12\t~
S\t12\t13\t100002
C\t2\t1\t2
S\t10\t11\t~
S\t12\t13\t0
";
    let sparse_bytes = pack_sparse_tsv(sparse);
    // Dense shard covering only rows 20..22 in permuted order 2,7,19.
    let dense = pack_tsv(SHARD_B_REORDERED);
    let mut out = Vec::new();
    merge_shards(
        vec![
            MergeSource::new("sparse.nr", Cursor::new(sparse_bytes)),
            MergeSource::new("dense.nr", Cursor::new(dense)),
        ],
        &mut out,
        MergeOptions::default(),
    )
    .unwrap();
    let rows = merged_rows(&out);
    let by_row: std::collections::BTreeMap<u64, Vec<Cell>> = rows
        .into_iter()
        .map(|(row, cells, _)| (row, cells))
        .collect();
    assert_eq!(
        by_row[&10],
        vec![Cell::Value(100000), Cell::Null, Cell::Absent]
    );
    assert_eq!(by_row[&11], vec![Cell::Null, Cell::Absent, Cell::Absent]);
    assert_eq!(
        by_row[&12],
        vec![Cell::Value(100002), Cell::Value(0), Cell::Absent]
    );
    assert_eq!(
        by_row[&20],
        vec![Cell::Absent, Cell::Value(4), Cell::Absent]
    );
    assert_eq!(by_row[&21], vec![Cell::Value(-5), Cell::Null, Cell::Absent]);
    assert_eq!(by_row[&22], vec![Cell::Null, Cell::Absent, Cell::Absent]);
}

#[test]
fn multiplier_scaled_values_merge_to_logical_values() {
    // The source stores raw tokens with factor -2; TSV cells are logical
    // values. Decode applies the scale and the merged archive stores the
    // exact logical result with a unit multiplier.
    let scaled = "\
NRINPUT\t2\t3
C\t7\tsignal
C\t2\tbaseline
C\t19\tunused
G\t10\t3\t7=-2
D\t10\t100000\t~\t-
D\t11\t~\t-\t-
D\t12\t100002\t0\t-
";
    let reordered = SHARD_B_REORDERED;
    let a = pack_tsv(scaled);
    let b = pack_tsv(reordered);
    let mut out = Vec::new();
    merge_shards(
        vec![MergeSource::new("scaled.nr", Cursor::new(a)), MergeSource::new("order.nr", Cursor::new(b))],
        &mut out,
        MergeOptions::default(),
    )
    .unwrap();
    let rows = merged_rows(&out);
    let by_row: std::collections::BTreeMap<u64, Vec<Cell>> =
        rows.into_iter().map(|(row, cells, _)| (row, cells)).collect();
    assert_eq!(by_row[&10], vec![Cell::Value(100000), Cell::Null, Cell::Absent]);
    assert_eq!(by_row[&11], vec![Cell::Null, Cell::Absent, Cell::Absent]);
    assert_eq!(by_row[&12], vec![Cell::Value(100002), Cell::Value(0), Cell::Absent]);
    assert_eq!(by_row[&21], vec![Cell::Value(-5), Cell::Null, Cell::Absent]);
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn cli_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let serial = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "nullraster-merge-test-{label}-{}-{nanos}-{serial}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_nullraster"))
}

#[test]
fn cli_merge_success_prints_lineage_and_provenance_reopens() {
    let dir = cli_dir("cli-ok");
    let a = dir.join("a.nr");
    let b = dir.join("b.nr");
    let out = dir.join("merged.nr");
    let a_tsv = dir.join("a.tsv");
    let b_tsv = dir.join("b.tsv");
    fs::write(&a_tsv, SHARD_A).unwrap();
    fs::write(&b_tsv, SHARD_B_REORDERED).unwrap();
    let pack = |input: &PathBuf, output: &PathBuf| {
        Command::new(bin())
            .args(["pack", &input.to_string_lossy(), &output.to_string_lossy()])
            .status()
            .unwrap()
            .success()
    };
    assert!(pack(&a_tsv, &a));
    assert!(pack(&b_tsv, &b));

    let output = Command::new(bin())
        .args([
            "merge",
            &a.to_string_lossy(),
            &b.to_string_lossy(),
            &out.to_string_lossy(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(out.exists());
    let stdout_bytes = output.stdout;
    let stdout = String::from_utf8(stdout_bytes.clone()).unwrap();
    assert!(stdout.contains("ordinal\tpath\tsize"));
    assert!(stdout.contains("a.nr") && stdout.contains("b.nr"));
    assert!(stdout.contains("10\t13\t57\t"));

    let prov = Command::new(bin())
        .args(["provenance", &out.to_string_lossy()])
        .output()
        .unwrap();
    assert!(
        prov.status.success(),
        "{}",
        String::from_utf8_lossy(&prov.stderr)
    );
    assert_eq!(prov.stdout, stdout_bytes);

    // Plain `inspect` reopens the archive and appends the lineage catalog.
    let inspect = Command::new(bin())
        .args(["inspect", "--index", "required", &out.to_string_lossy()])
        .output()
        .unwrap();
    assert!(
        inspect.status.success(),
        "{}",
        String::from_utf8_lossy(&inspect.stderr)
    );
    let inspect_text = String::from_utf8(inspect.stdout).unwrap();
    assert!(inspect_text.contains("group\trow_start\trow_end"));
    assert!(inspect_text.contains("ordinal\tpath\tsize"));
    assert!(inspect_text.contains("a.nr") && inspect_text.contains("b.nr"));
}

#[test]
fn cli_overlap_failure_names_sources_and_publishes_nothing() {
    let dir = cli_dir("cli-overlap");
    let a = dir.join("a.nr");
    let c = dir.join("c.nr");
    let out = dir.join("would-be.nr");
    let a_tsv = dir.join("a.tsv");
    let c_tsv = dir.join("c.tsv");
    fs::write(&a_tsv, SHARD_A).unwrap();
    fs::write(
        &c_tsv,
        "\
NRINPUT\t2\t3
C\t7\tsignal
C\t2\tbaseline
C\t19\tunused
G\t11\t3
D\t11\t9\t~\t-
D\t12\t8\t1\t-
D\t13\t7\t2\t-
",
    )
    .unwrap();
    assert!(Command::new(bin())
        .args(["pack", &a_tsv.to_string_lossy(), &a.to_string_lossy()])
        .status()
        .unwrap()
        .success());
    assert!(Command::new(bin())
        .args(["pack", &c_tsv.to_string_lossy(), &c.to_string_lossy()])
        .status()
        .unwrap()
        .success());

    let output = Command::new(bin())
        .args([
            "merge",
            &a.to_string_lossy(),
            &c.to_string_lossy(),
            &out.to_string_lossy(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("overlap"), "stderr: {stderr}");
    assert!(stderr.contains("a.nr") && stderr.contains("c.nr"));
    assert!(stderr.contains("rows 10:13") && stderr.contains("rows 11:14"));
    assert!(
        !out.exists(),
        "failed merge must not create the target path"
    );
    let leftovers: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".nullraster-") && name.ends_with(".part"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "staging files left behind: {leftovers:?}"
    );
}

#[test]
fn cli_corrupt_group_failure_names_source_and_offset() {
    let dir = cli_dir("cli-bad");
    let bad = dir.join("bad.nr");
    let good = dir.join("good.nr");
    let out = dir.join("merged.nr");
    let a_tsv = dir.join("a.tsv");
    let b_tsv = dir.join("b.tsv");
    fs::write(&a_tsv, SHARD_A).unwrap();
    fs::write(&b_tsv, SHARD_B_REORDERED).unwrap();
    assert!(Command::new(bin())
        .args(["pack", &a_tsv.to_string_lossy(), &bad.to_string_lossy()])
        .status()
        .unwrap()
        .success());
    assert!(Command::new(bin())
        .args(["pack", &b_tsv.to_string_lossy(), &good.to_string_lossy()])
        .status()
        .unwrap()
        .success());

    let mut bytes = fs::read(&bad).unwrap();
    let reader = SeekReader::open(
        Cursor::new(bytes.clone()),
        nullraster::archive::Options::default(),
        nullraster::archive::IndexMode::Rebuild,
    )
    .unwrap();
    let group_offset = reader.index().entries()[0].origin.offset as usize;
    drop(reader);
    bytes[group_offset + FRAME_HEADER + 20] ^= 0x01;
    fs::write(&bad, bytes).unwrap();

    let output = Command::new(bin())
        .args([
            "merge",
            &bad.to_string_lossy(),
            &good.to_string_lossy(),
            &out.to_string_lossy(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("bad.nr"), "stderr: {stderr}");
    assert!(stderr.contains("checksum@"), "stderr: {stderr}");
    assert!(!out.exists());
}
