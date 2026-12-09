//! Text form for a batch request list.
//!
//! The spec is tab-separated and newline-terminated, mirroring the rest of the
//! NullRaster text forms. A minimal file looks like:
//!
//! ```text
//! NRBATCH	1
//! R	first	11:22	7,2,7
//! R	second	*	7
//! ```
//!
//! Blank lines and lines beginning with `#` are ignored. Each `R` record carries
//! a unique output tag, the request window (`*` for the whole archive or
//! `START:END` half-open rows, possibly empty) and an ordered, comma-separated
//! column list. Column IDs may repeat; an empty column field selects no columns.

use std::collections::BTreeSet;

use crate::rows::RowSpan;
use crate::wire::{Code, Fault, Result};

use super::BatchRequest;

pub const SPEC_KIND: &str = "NRBATCH";
pub const SPEC_VERSION: &str = "1";
pub const TAG_MAX_LEN: usize = 64;

/// Parse a complete batch request specification.
///
/// Returned requests keep the file order; the batch engine never reorders them
/// for delivery alignment even though physical groups are scanned in archive
/// order.
pub fn parse_spec(text: &str) -> Result<Vec<BatchRequest>> {
    let mut requests = Vec::new();
    let mut tags = BTreeSet::new();
    let mut offset = 0usize;
    let mut header_seen = false;
    for (line_number, raw_line) in text.split('\n').enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let line_start = offset;
        offset = offset.saturating_add(raw_line.len()).saturating_add(1);
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        if !header_seen {
            if fields.len() != 2 || fields[0] != SPEC_KIND || fields[1] != SPEC_VERSION {
                return Err(Fault::new(
                    Code::Export,
                    line_start as u64,
                    format!("line {} must start with {SPEC_KIND}\t{SPEC_VERSION}", line_number + 1),
                ));
            }
            header_seen = true;
            continue;
        }
        if fields.is_empty() || fields[0] != "R" {
            return Err(Fault::new(
                Code::Export,
                line_start as u64,
                format!("line {} must be an R request record", line_number + 1),
            ));
        }
        if fields.len() != 4 {
            return Err(Fault::new(
                Code::Export,
                line_start as u64,
                format!("line {} R record requires TAG, WINDOW and COLUMNS fields", line_number + 1),
            ));
        }
        let tag = validate_tag(fields[1], line_start as u64)?;
        if !tags.insert(tag.to_owned()) {
            return Err(Fault::new(
                Code::Export,
                line_start as u64,
                format!("duplicate batch request tag {tag}"),
            ));
        }
        let range = parse_window(fields[2], line_start as u64)?;
        let columns = parse_columns(fields[3], line_start as u64)?;
        requests.push(BatchRequest {
            tag: Some(tag.to_owned()),
            range,
            columns: Some(columns),
        });
    }
    if !header_seen {
        return Err(Fault::new(Code::Export, 0, "batch spec is missing the NRBATCH header"));
    }
    if requests.is_empty() {
        return Err(Fault::new(Code::Export, 0, "batch spec contains no R requests"));
    }
    Ok(requests)
}

/// Parse one compact inline request: `TAG|WINDOW` or `TAG|WINDOW|COLUMNS`.
///
/// Without a column field every schema column is selected in schema order. With
/// a trailing empty column field (`tag|*|`) the projection is zero-width.
pub fn parse_inline_request(text: &str) -> Result<BatchRequest> {
    let fields: Vec<&str> = text.split('|').collect();
    if !matches!(fields.len(), 2 | 3) {
        return Err(Fault::new(
            Code::Export,
            0,
            "inline request must be TAG|WINDOW or TAG|WINDOW|COLUMNS",
        ));
    }
    let tag = validate_tag(fields[0], 0)?;
    let range = parse_window(fields[1], 0)?;
    let columns = match fields.len() {
        2 => None,
        3 => Some(parse_columns(fields[2], 0)?),
        _ => unreachable!("field count checked"),
    };
    Ok(BatchRequest { tag: Some(tag.to_owned()), range, columns })
}

/// Validate a request tag used as an output file stem.
pub fn validate_tag(tag: &str, offset: u64) -> Result<&str> {
    let valid = !tag.is_empty()
        && tag.len() <= TAG_MAX_LEN
        && tag != "."
        && tag != ".."
        && tag.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'));
    if !valid {
        return Err(Fault::new(
            Code::Export,
            offset,
            format!("batch tag must use 1–{TAG_MAX_LEN} ASCII letters, digits, '_', '-' or '.'"),
        ));
    }
    Ok(tag)
}

/// Parse `*` or a canonical nonnegative `START:END` half-open window.
pub fn parse_window(text: &str, offset: u64) -> Result<Option<RowSpan>> {
    if text == "*" {
        return Ok(None);
    }
    let (start, end) = text.split_once(':').ok_or_else(|| {
        Fault::new(Code::Interval, offset, "batch window must be '*' or START:END")
    })?;
    let start = canonical_number::<u64>(start, offset, "window start")?;
    let end = canonical_number::<u64>(end, offset, "window end")?;
    let span = RowSpan::new(start, end).map_err(|_| {
        Fault::new(Code::Interval, offset, "batch window end precedes its start")
    })?;
    Ok(Some(span))
}

/// Parse a comma-separated ordered column list. An empty string is an empty
/// projection; IDs must be positive canonical decimal integers and may repeat.
pub fn parse_columns(text: &str, offset: u64) -> Result<Vec<u16>> {
    if text.is_empty() {
        return Ok(Vec::new());
    }
    let mut columns = Vec::new();
    for field in text.split(',') {
        let id = canonical_number::<u16>(field, offset, "column id")?;
        if id == 0 {
            return Err(Fault::new(Code::Column, offset, "column IDs start at 1"));
        }
        columns.push(id);
    }
    Ok(columns)
}

fn canonical_number<T>(text: &str, offset: u64, what: &str) -> Result<T>
where
    T: std::str::FromStr + ToString,
{
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Fault::new(Code::Export, offset, format!("{what} must be a nonnegative decimal integer")));
    }
    let value = text.parse::<T>().map_err(|_| {
        Fault::new(Code::Export, offset, format!("{what} is out of range"))
    })?;
    if value.to_string() != text {
        return Err(Fault::new(Code::Export, offset, format!("{what} is not canonical")));
    }
    Ok(value)
}

/// Render requests back into the spec text form (used by fixtures and docs).
pub fn render_spec(requests: &[BatchRequest]) -> String {
    let mut output = String::new();
    output.push_str(&format!("{SPEC_KIND}\t{SPEC_VERSION}\n"));
    for request in requests {
        let tag = request.tag.as_deref().unwrap_or("request");
        let window = match request.range {
            Some(span) => format!("{}:{}", span.start(), span.end()),
            None => "*".to_owned(),
        };
        let columns = match &request.columns {
            Some(ids) => ids.iter().map(u16::to_string).collect::<Vec<_>>().join(","),
            None => String::new(),
        };
        output.push_str(&format!("R\t{tag}\t{window}\t{columns}\n"));
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_shuffled_spec_with_repeated_and_empty_windows() {
        let text = "# comment\n\nNRBATCH\t1\nR\tlate\t20:23\t2,7,2\nR\tearly\t11:22\t7,2,7\nR\tall\t*\t\nR\tempty\t12:12\t7\n";
        let requests = parse_spec(text).unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].tag.as_deref(), Some("late"));
        assert_eq!(requests[0].range.unwrap().start(), 20);
        assert_eq!(requests[0].columns.as_deref(), Some([2, 7, 2].as_slice()));
        assert_eq!(requests[1].columns.as_deref(), Some([7, 2, 7].as_slice()));
        assert_eq!(requests[2].range, None);
        assert_eq!(requests[2].columns.as_deref(), Some(&[][..]));
        assert!(requests[3].range.unwrap().is_empty());
    }

    #[test]
    fn rejects_malformed_specs() {
        assert!(parse_spec("R\ta\t*\t7\n").is_err());
        assert!(parse_spec("NRBATCH\t2\nR\ta\t*\t7\n").is_err());
        assert!(parse_spec("NRBATCH\t1\nR\ta\t2:1\t7\n").is_err());
        assert!(parse_spec("NRBATCH\t1\nR\ta\t1:2\t0,7\n").is_err());
        assert!(parse_spec("NRBATCH\t1\nR\tbad/tag\t*\t7\n").is_err());
        assert!(parse_spec("NRBATCH\t1\nR\ta\t*\t7\nR\ta\t*\t2\n").is_err());
        assert!(parse_spec("NRBATCH\t1\n").is_err());
        assert!(parse_spec("NRBATCH\t1\nR\ta\t*\t7\textra\n").is_err());
    }

    #[test]
    fn inline_request_supports_omitted_and_explicit_columns() {
        let all = parse_inline_request("alpha|11:22").unwrap();
        assert_eq!(all.tag.as_deref(), Some("alpha"));
        assert_eq!(all.columns, None);
        let empty = parse_inline_request("beta|*|").unwrap();
        assert_eq!(empty.columns.as_deref(), Some(&[][..]));
        let repeated = parse_inline_request("gamma|*|7,2,7").unwrap();
        assert_eq!(repeated.columns.as_deref(), Some([7, 2, 7].as_slice()));
        assert!(parse_inline_request("bad|1:2:3").is_err());
    }

    #[test]
    fn render_round_trips() {
        let requests = parse_spec("NRBATCH\t1\nR\ta\t11:22\t7,2,7\n").unwrap();
        let rendered = render_spec(&requests);
        assert_eq!(rendered, "NRBATCH\t1\nR\ta\t11:22\t7,2,7\n");
        assert_eq!(parse_spec(&rendered).unwrap(), requests);
    }
}
