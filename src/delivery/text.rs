use std::fmt;

use crate::rows::{Cell, Origin, RowSpan};
use crate::wire::{Code, Fault, Result};

use super::line::{decimal, Record};

pub struct TextCell(Cell);

impl fmt::Display for TextCell {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Cell::Absent => output.write_str("-"),
            Cell::Null => output.write_str("~"),
            Cell::Value(number) => write!(output, "{number}"),
            Cell::Fixed(number) => output.write_str(&format_fixed(number)),
        }
    }
}

pub fn format_cell(cell: Cell) -> impl fmt::Display {
    TextCell(cell)
}

pub fn parse_cell(text: &str, offset: u64) -> Result<Cell> {
    parse_cell_for(text, offset, false)
}

pub fn parse_cell_for(text: &str, offset: u64, fixed_point: bool) -> Result<Cell> {
    match text {
        "-" => Ok(Cell::Absent),
        "~" => Ok(Cell::Null),
        _ if fixed_point => parse_fixed(text, offset).map(Cell::Fixed),
        _ => decimal(text, offset).map(Cell::Value),
    }
}

pub(super) fn read_cell(row: &mut Record<'_>, fixed_point: bool) -> Result<Cell> {
    let (text, offset) = row.raw()?;
    parse_cell_for(text, offset, fixed_point)
}

pub(super) fn read_span(row: &mut Record<'_>) -> Result<RowSpan> {
    let position = row.position();
    let start = row.number()?;
    let end = row.number()?;
    RowSpan::new(start, end)
        .map_err(|_| Fault::new(Code::Interval, position, "record has reversed row interval"))
}

pub(super) fn read_origin(row: &mut Record<'_>) -> Result<Origin> {
    let position = row.position();
    let offset = row.number()?;
    let end = row.number()?;
    let checksum = row.number()?;
    if end <= offset {
        return Err(Fault::new(Code::Export, position, "nonpositive source extent"));
    }
    Ok(Origin { offset, end, checksum })
}

pub(super) fn header(parts: &str, span: RowSpan, origin: Origin) -> String {
    format!(
        "{parts}\t{}\t{}\t{}\t{}\t{}",
        span.start(),
        span.end(),
        origin.offset,
        origin.end,
        origin.checksum,
    )
}

/// Number of decimal places used by version 3 fixed-point readings.
pub const FIXED_PLACES: u32 = 4;

fn power() -> i128 {
    10i128.pow(FIXED_PLACES)
}

/// Render a scaled fixed-point number in units of 1/10^4 with exactly four
/// fractional digits. This never truncates or rounds the stored value.
pub fn format_fixed(number: i64) -> String {
    let magnitude = u64::from(number.unsigned_abs());
    let whole = magnitude / 10u64.pow(FIXED_PLACES);
    let fraction = magnitude % 10u64.pow(FIXED_PLACES);
    let sign = if number < 0 { "-" } else { "" };
    format!("{sign}{whole}.{fraction:0width$}", width = FIXED_PLACES as usize)
}

/// Parse a canonical signed fixed-point decimal with at most four fractional
/// digits into units of 1/10^4. Integers such as `12` and short fractions
/// such as `0.5` are accepted, but leading zeros, a plus sign, missing digits
/// and a negative zero are not.
pub fn parse_fixed(text: &str, offset: u64) -> Result<i64> {
    let bytes = text.as_bytes();
    let negative = bytes.first() == Some(&b'-');
    let digits = if negative { &bytes[1..] } else { bytes };
    let (whole_bytes, fraction_bytes, fraction_digits) = match digits.iter().position(|&byte| byte == b'.') {
        Some(dot) => {
            let fraction = &digits[dot + 1..];
            if fraction.is_empty() || fraction.iter().any(|byte| !byte.is_ascii_digit()) {
                return Err(Fault::new(Code::Export, offset, "invalid fixed-point field"));
            }
            (&digits[..dot], fraction, fraction.len())
        }
        None => (digits, &[][..], 0),
    };
    let valid_whole = !whole_bytes.is_empty()
        && whole_bytes.iter().all(|byte| byte.is_ascii_digit());
    if !valid_whole || (!negative && bytes.first() == Some(&b'+')) {
        return Err(Fault::new(Code::Export, offset, "invalid fixed-point field"));
    }
    if whole_bytes.len() > 1 && whole_bytes[0] == b'0' {
        return Err(Fault::new(Code::Export, offset, "noncanonical fixed-point field"));
    }
    if fraction_digits > FIXED_PLACES as usize {
        return Err(Fault::new(Code::Export, offset, "fixed-point field has too many decimal places"));
    }
    let whole = parse_digits(whole_bytes, offset)?;
    let fraction = if fraction_digits == 0 {
        0
    } else {
        parse_digits(fraction_bytes, offset)? * 10i128.pow(FIXED_PLACES - fraction_digits as u32)
    };
    let magnitude = whole.checked_mul(power())
        .and_then(|value| value.checked_add(fraction))
        .filter(|&magnitude| magnitude <= (i128::from(i64::MAX) + i128::from(negative)))
        .ok_or_else(|| Fault::new(Code::Integer, offset, "fixed-point field exceeds signed range"))?;
    if negative && magnitude != 0 {
        return Ok((i128::from(-magnitude)) as i64);
    }
    if negative {
        return Err(Fault::new(Code::Export, offset, "noncanonical negative zero"));
    }
    Ok(magnitude as i64)
}

fn parse_digits(bytes: &[u8], offset: u64) -> Result<i128> {
    if bytes.is_empty() {
        return Err(Fault::new(Code::Export, offset, "empty numeric field"));
    }
    let mut value = 0i128;
    for &byte in bytes {
        value = value.checked_mul(10)
            .and_then(|value| value.checked_add(i128::from(byte - b'0')))
            .ok_or_else(|| Fault::new(Code::Integer, offset, "fixed-point field exceeds signed range"))?;
    }
    Ok(value)
}
