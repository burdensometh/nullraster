use std::io::Cursor;

use nullraster::archive::{IndexMode, Options, SeekReader};
use nullraster::delivery::pack_table;
use nullraster::meter::Limits;
use nullraster::rows::{Cell, Event, Query, RowSpan};
use nullraster::wire::Code;

const TABLE: &[u8] = include_bytes!("../samples/telemetry.tsv");

fn source() -> Vec<u8> {
    pack_table(TABLE, Vec::new(), Limits::default(), true).unwrap()
}

#[test]
fn repetition_from_one_to_twenty_four_keeps_three_row_decode_peak_at_three_cells() {
    let bytes = source();
    for repetitions in 1..=24u16 {
        let columns = vec![7u16; repetitions as usize];
        let options = Options {
            // Full three-row group 20..23: one distinct source column over
            // three rows means three decoded cells, regardless of slot count.
            query: Query { range: Some(RowSpan::new(20, 23).unwrap()), columns: Some(columns.clone()) },
            limits: Limits { cells: 3, ..Limits::default() },
            ..Options::default()
        };
        let mut seek = SeekReader::open(Cursor::new(&bytes), options, IndexMode::Required).unwrap();
        let Event::Data(batch) = seek.next_event().unwrap().unwrap() else { panic!("expected data") };
        assert_eq!(batch.columns(), columns.as_slice(), "slot order is preserved");
        let expected = [
            vec![Cell::Absent; repetitions as usize],
            vec![Cell::Value(-5); repetitions as usize],
            vec![Cell::Null; repetitions as usize],
        ];
        assert_eq!(batch.row(20), Some(expected[0].as_slice()));
        assert_eq!(batch.row(21), Some(expected[1].as_slice()));
        assert_eq!(batch.row(22), Some(expected[2].as_slice()));
        assert!(seek.next_event().unwrap().is_none());
        assert_eq!(
            seek.evidence().metrics.peak_cells, 3,
            "repetition {repetitions} must not inflate the decode peak",
        );
    }
}

#[test]
fn interleaved_repetition_keeps_slot_order_and_distinguishes_all_three_states() {
    let bytes = source();
    // Interleaved, non-contiguous repeats; column 19 is never stored (absent).
    let columns = vec![7u16, 2, 7, 19, 2, 7];
    let options = Options {
        query: Query { range: Some(RowSpan::new(10, 13).unwrap()), columns: Some(columns.clone()) },
        limits: Limits { cells: 9, ..Limits::default() },
        ..Options::default()
    };
    let mut seek = SeekReader::open(Cursor::new(&bytes), options, IndexMode::Required).unwrap();
    let Event::Data(batch) = seek.next_event().unwrap().unwrap() else { panic!("expected data") };
    assert_eq!(batch.columns(), columns.as_slice());
    // Three distinct source columns x three rows = nine decoded cells, not 18.
    assert_eq!(seek.evidence().metrics.peak_cells, 9);
    // Row 12 exercises value (incl. an explicit zero), null and absent together.
    assert_eq!(
        batch.row(12),
        Some([
            Cell::Value(100002), Cell::Value(0), Cell::Value(100002),
            Cell::Absent, Cell::Value(0), Cell::Value(100002),
        ].as_slice()),
    );
    // Row 11: null vs absent stay distinct after fan-out.
    assert_eq!(
        batch.row(11),
        Some([
            Cell::Null, Cell::Absent, Cell::Null,
            Cell::Absent, Cell::Absent, Cell::Null,
        ].as_slice()),
    );
}

#[test]
fn distinct_source_columns_still_count_toward_the_decode_budget() {
    let bytes = source();
    // Two distinct stored columns over one row need two decoded cells, over a limit of one.
    let options = Options {
        query: Query {
            range: Some(RowSpan::new(21, 22).unwrap()),
            columns: Some(vec![7, 2]),
        },
        limits: Limits { cells: 1, ..Limits::default() },
        ..Options::default()
    };
    let fault = SeekReader::open(Cursor::new(&bytes), options, IndexMode::Required)
        .and_then(|mut reader| reader.next_event())
        .unwrap_err();
    assert_eq!(fault.code, Code::Limit);
}

#[test]
fn damaged_content_is_not_accepted_just_because_the_column_is_repeated_or_unselected() {
    use nullraster::archive::Damage;
    use nullraster::rows::GROUP_PREFIX;
    use nullraster::wire::{crc32, FRAME_HEADER};

    fn first_group(bytes: &[u8]) -> usize {
        let reader = SeekReader::open(Cursor::new(bytes), Options::default(), IndexMode::Rebuild).unwrap();
        reader.index().entries()[0].origin.offset as usize
    }

    let mut bytes = source();
    let first = first_group(&bytes);
    // Corrupt a payload byte inside the first stored column and re-sign the frame,
    // so the damage is a payload (run/value) fault rather than a checksum stop.
    let corrupt = first + FRAME_HEADER + GROUP_PREFIX + 16;
    bytes[corrupt] ^= 1;
    let len = u32::from_le_bytes(bytes[first + 4..first + 8].try_into().unwrap()) as usize;
    let start = first + FRAME_HEADER;
    let crc = crc32(&bytes[start..start + len]);
    bytes[first + 8..first + 12].copy_from_slice(&crc.to_le_bytes());
    let crc = crc32(&bytes[first..first + 12]);
    bytes[first + 12..start].copy_from_slice(&crc.to_le_bytes());

    // Even when the damaged column is the only output source, repeated many times.
    let repeated = Options {
        damage: Damage::Report,
        query: Query { range: Some(RowSpan::new(10, 13).unwrap()), columns: Some(vec![7; 8]) },
        ..Options::default()
    };
    let mut reader = SeekReader::open(Cursor::new(&bytes), repeated, IndexMode::Rebuild).unwrap();
    match reader.next_event().unwrap().unwrap() {
        Event::Gap(gap) => assert_ne!(gap.fault.code, Code::Limit),
        Event::Data(_) => panic!("damaged column must not decode as normal data"),
    }

    // And when the damaged column is omitted from the projection it is still validated.
    let omitted = Options {
        damage: Damage::Report,
        query: Query { range: Some(RowSpan::new(10, 13).unwrap()), columns: Some(vec![2]) },
        ..Options::default()
    };
    let mut reader = SeekReader::open(Cursor::new(&bytes), omitted, IndexMode::Rebuild).unwrap();
    match reader.next_event().unwrap().unwrap() {
        Event::Gap(gap) => assert_ne!(gap.fault.code, Code::Limit),
        Event::Data(_) => panic!("damaged unselected column must still surface as a gap"),
    }
}
