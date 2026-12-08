//! Row filters for inspected exports.
//!
//! A filter is a set of predicates over schema column IDs. Predicates may name
//! columns that are not part of the requested projection: the archive reader
//! decodes those columns internally while the exchange manifest still only
//! lists the exported result columns.
//!
//! The three predicate kinds map directly onto the three cell states of the
//! format: a signed integer comparison against a threshold (`>`), an explicit
//! supplied empty cell (`~`), and an absent field (`-`, no value supplied for
//! that row in the group). Multiple conditions are combined with a global
//! intersection (AND) or union (OR).

use std::collections::BTreeMap;

use crate::meter::Limits;
use crate::wire::{Code, Fault, Result};

use super::{Cell, Schema};

/// The kind of a single filter predicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConditionKind {
    /// `column > threshold`; true only for `Cell::Value` strictly above the
    /// threshold. Null and absent cells never satisfy a numeric predicate.
    GreaterThan,
    /// The cell is an explicit null (`~`).
    ExplicitNull,
    /// The cell is absent (`-`): the measurement point was not supplied for
    /// this row in the group (including a column omitted by the whole group).
    Absent,
}

impl ConditionKind {
    /// Canonical token used in the exchange filter descriptor.
    pub fn wire(self) -> &'static str {
        match self {
            Self::GreaterThan => "gt",
            Self::ExplicitNull => "null",
            Self::Absent => "absent",
        }
    }

    pub fn parse_wire(text: &str, offset: u64) -> Result<Self> {
        match text {
            "gt" => Ok(Self::GreaterThan),
            "null" => Ok(Self::ExplicitNull),
            "absent" => Ok(Self::Absent),
            _ => Err(Fault::new(
                Code::Export,
                offset,
                format!("unknown filter predicate {text:?}"),
            )),
        }
    }

    /// Stable tag byte for the digest canonicalization.
    pub fn tag(self) -> u8 {
        match self {
            Self::GreaterThan => 0,
            Self::ExplicitNull => 1,
            Self::Absent => 2,
        }
    }
}

/// One predicate on one column. `threshold` is meaningful only for
/// [`ConditionKind::GreaterThan`] and is zero otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Condition {
    pub column: u16,
    pub kind: ConditionKind,
    pub threshold: i64,
}

impl Condition {
    pub fn greater(column: u16, threshold: i64) -> Self {
        Self {
            column,
            kind: ConditionKind::GreaterThan,
            threshold,
        }
    }

    /// Alias for [`Condition::greater`].
    pub fn gt(column: u16, threshold: i64) -> Self {
        Self::greater(column, threshold)
    }

    pub fn explicit_null(column: u16) -> Self {
        Self {
            column,
            kind: ConditionKind::ExplicitNull,
            threshold: 0,
        }
    }

    /// Alias for [`Condition::explicit_null`].
    pub fn is_null(column: u16) -> Self {
        Self::explicit_null(column)
    }

    pub fn absent(column: u16) -> Self {
        Self {
            column,
            kind: ConditionKind::Absent,
            threshold: 0,
        }
    }

    /// Alias for [`Condition::absent`].
    pub fn missing(column: u16) -> Self {
        Self::absent(column)
    }

    /// Evaluate the predicate against one decoded cell.
    pub fn test(self, cell: Cell) -> bool {
        match self.kind {
            ConditionKind::GreaterThan => {
                matches!(cell, Cell::Value(value) if value > self.threshold)
            }
            ConditionKind::ExplicitNull => cell == Cell::Null,
            ConditionKind::Absent => cell == Cell::Absent,
        }
    }

    /// Canonical compact specification, e.g. `7>100000`, `2~`, `19-`.
    pub fn canonical(self) -> String {
        match self.kind {
            ConditionKind::GreaterThan => format!("{}>{}", self.column, self.threshold),
            ConditionKind::ExplicitNull => format!("{}~", self.column),
            ConditionKind::Absent => format!("{}-", self.column),
        }
    }
}

/// How several conditions are combined.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Combine {
    /// Intersection: every condition must hold (logical AND).
    #[default]
    Intersection,
    /// Union: at least one condition must hold (logical OR).
    Union,
}

impl Combine {
    /// Convenience aliases for construction by the common boolean names.
    pub const AND: Self = Self::Intersection;
    pub const OR: Self = Self::Union;
    #[allow(non_upper_case_globals)]
    pub const And: Self = Self::Intersection;
    #[allow(non_upper_case_globals)]
    pub const Or: Self = Self::Union;

    pub fn wire(self) -> &'static str {
        match self {
            Self::Intersection => "and",
            Self::Union => "or",
        }
    }

    pub fn parse(text: &str) -> Result<Self> {
        Self::parse_at(text, 0)
    }

    pub fn parse_at(text: &str, offset: u64) -> Result<Self> {
        match text.trim().to_ascii_lowercase().as_str() {
            "and" | "intersection" | "all" | "&" | "&&" => Ok(Self::Intersection),
            "or" | "union" | "any" | "|" | "||" => Ok(Self::Union),
            _ => Err(Fault::new(
                Code::Export,
                offset,
                format!(
                    "filter combine must be and/intersection/all or or/union/any, got {text:?}"
                ),
            )),
        }
    }

    /// Combine per-condition outcomes. An empty condition list vacuously
    /// passes under both modes; callers normally treat an empty filter as
    /// "no filtering".
    pub fn combine(self, mut outcomes: impl Iterator<Item = bool>) -> bool {
        match self {
            Self::Intersection => outcomes.all(|outcome| outcome),
            Self::Union => outcomes.any(|outcome| outcome),
        }
    }
}

/// A compiled row filter: an ordered list of conditions plus their combination.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Filter {
    pub conditions: Vec<Condition>,
    pub combine: Combine,
}

impl Filter {
    pub fn new(conditions: Vec<Condition>, combine: Combine) -> Self {
        Self {
            conditions,
            combine,
        }
    }

    pub fn intersection(conditions: Vec<Condition>) -> Self {
        Self::new(conditions, Combine::Intersection)
    }

    /// Alias for [`Filter::intersection`] (logical AND of all conditions).
    pub fn and(conditions: Vec<Condition>) -> Self {
        Self::intersection(conditions)
    }

    pub fn union(conditions: Vec<Condition>) -> Self {
        Self::new(conditions, Combine::Union)
    }

    /// Alias for [`Filter::union`] (logical OR of all conditions).
    pub fn or(conditions: Vec<Condition>) -> Self {
        Self::union(conditions)
    }

    pub fn is_empty(&self) -> bool {
        self.conditions.is_empty()
    }

    /// Canonical descriptor stored in the exchange manifest:
    /// `and\t7>100000,2~,19-`.
    pub fn descriptor(&self) -> String {
        let spec = self
            .conditions
            .iter()
            .map(|condition| condition.canonical())
            .collect::<Vec<_>>()
            .join(",");
        format!("{}\t{spec}", self.combine.wire())
    }

    /// Validate every condition against the archive schema and configured
    /// column budget. Unknown filter columns are rejected even when they are
    /// not part of the export projection.
    pub fn validate(&self, schema: &Schema, limits: &Limits) -> Result<()> {
        limits.check(crate::meter::Allocation::Columns, self.conditions.len(), 0)?;
        for condition in &self.conditions {
            if condition.column == 0 {
                return Err(Fault::new(Code::Column, 0, "filter column IDs start at 1"));
            }
            if schema.column(condition.column).is_none() {
                return Err(Fault::new(
                    Code::Column,
                    0,
                    format!("filter references unknown column {}", condition.column),
                ));
            }
        }
        Ok(())
    }

    /// Evaluate the filter for one decoded row. `positions` maps each column
    /// ID to its stride position inside the wide (projection plus filter
    /// columns) row slice. The caller must guarantee every condition column
    /// is present.
    pub fn evaluate(&self, row: &[Cell], positions: &BTreeMap<u16, usize>) -> bool {
        let outcomes = self.conditions.iter().map(|condition| {
            let position = positions[&condition.column];
            condition.test(row[position])
        });
        self.combine.combine(outcomes)
    }

    /// Parse a comma- or semicolon-separated condition specification.
    ///
    /// Accepted per-condition forms (whitespace is ignored):
    /// - `7>100000`, `7:gt:100000`, `7:gt=100000`, `7=>100000`, `7gt100000`
    /// - `2~`, `2:null`, `2=null`, `2:explicit-null`
    /// - `19-`, `19:absent`, `19=absent`, `19:missing`
    /// - `7:100000` as a numeric greater-than shorthand
    pub fn parse_spec(text: &str) -> Result<Vec<Condition>> {
        let mut conditions = Vec::new();
        for part in text.split(|byte| byte == ',' || byte == ';') {
            let compact: String = part
                .chars()
                .filter(|character| !character.is_whitespace())
                .collect();
            if compact.is_empty() {
                continue;
            }
            conditions.push(parse_condition(&compact)?);
        }
        if conditions.is_empty() {
            return Err(Fault::new(
                Code::Export,
                0,
                "filter specification contains no conditions",
            ));
        }
        Ok(conditions)
    }
}

fn parse_condition(text: &str) -> Result<Condition> {
    let digit_end = text
        .bytes()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    if digit_end == 0 {
        return Err(Fault::new(
            Code::Export,
            0,
            format!("filter condition {text:?} must start with a column ID"),
        ));
    }
    let column_text = &text[..digit_end];
    let column: u16 = column_text.parse().map_err(|_| {
        Fault::new(
            Code::Column,
            0,
            format!("filter column ID {column_text} is out of range"),
        )
    })?;
    if column == 0 {
        return Err(Fault::new(Code::Column, 0, "filter column IDs start at 1"));
    }
    let rest = &text[digit_end..];
    if rest.is_empty() {
        return Err(Fault::new(
            Code::Export,
            0,
            format!("filter condition for column {column} needs a predicate (>value, ~, or -)"),
        ));
    }
    if rest.starts_with(">=") {
        return Err(Fault::new(
            Code::Export,
            0,
            format!(
                "filter on column {column} supports strict '>'; the {text:?} form is not supported"
            ),
        ));
    }

    // Infix marker forms: `7>100`, `7~`, `7-`, and `7=...` dispatch.
    let (marker, payload) = match rest.as_bytes()[0] {
        b'>' => (Marker::Greater, &rest[1..]),
        b'~' => (Marker::Null, &rest[1..]),
        b'-' => (Marker::Absent, &rest[1..]),
        b'=' => (Marker::Equals, &rest[1..]),
        b':' => (Marker::Colon, &rest[1..]),
        b'g' | b'G' => (Marker::Keyword, rest),
        _ => {
            return Err(Fault::new(
                Code::Export,
                0,
                format!("filter condition {text:?} uses an unsupported predicate"),
            ));
        }
    };

    match marker {
        Marker::Greater => parse_greater(column, payload, text),
        Marker::Null => {
            if !payload.is_empty() {
                return Err(Fault::new(
                    Code::Export,
                    0,
                    format!("null predicate for column {column} takes no value"),
                ));
            }
            Ok(Condition::explicit_null(column))
        }
        Marker::Absent => {
            if !payload.is_empty() {
                return Err(Fault::new(
                    Code::Export,
                    0,
                    format!("absent predicate for column {column} is a trailing '-' (numeric comparisons use '>')"),
                ));
            }
            Ok(Condition::absent(column))
        }
        Marker::Equals => parse_predicate_keyword(column, payload, text),
        Marker::Colon => parse_colon_payload(column, payload, text),
        Marker::Keyword => parse_keyword_direct(column, rest, text),
    }
}

enum Marker {
    Greater,
    Null,
    Absent,
    Equals,
    Colon,
    Keyword,
}

fn parse_greater(column: u16, payload: &str, original: &str) -> Result<Condition> {
    let threshold = parse_threshold(payload.trim(), column, original)?;
    Ok(Condition::greater(column, threshold))
}

fn parse_threshold(text: &str, column: u16, original: &str) -> Result<i64> {
    if text.is_empty() {
        return Err(Fault::new(
            Code::Export,
            0,
            format!("filter '>' on column {column} needs an integer threshold"),
        ));
    }
    let digits = text.strip_prefix('-').unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Fault::new(
            Code::Export,
            0,
            format!("filter threshold in {original:?} must be a signed decimal integer"),
        ));
    }
    text.parse::<i64>().map_err(|_| {
        Fault::new(
            Code::Limit,
            0,
            format!("filter threshold {text} for column {column} is outside i64 range"),
        )
    })
}

/// Parse `gt:100`, `gt=100`, `null`, `absent`, ... after a `:` or `=`.
fn parse_predicate_keyword(column: u16, payload: &str, original: &str) -> Result<Condition> {
    let payload = payload.trim();
    if payload.is_empty() {
        return Err(Fault::new(
            Code::Export,
            0,
            format!("filter condition {original:?} is missing its predicate"),
        ));
    }
    // `7=>100` reaches here as payload `>100`.
    if let Some(value) = payload.strip_prefix('>') {
        return parse_greater(column, value, original);
    }
    // Split a keyword from an optional value on ':' or '='.
    let (keyword, value) = match payload.find(|c: char| c == ':' || c == '=') {
        Some(index) => (&payload[..index], Some(&payload[index + 1..])),
        None => (payload, None),
    };
    match keyword.to_ascii_lowercase().as_str() {
        "gt" | "greater" | "greater-than" | ">" => {
            let value = value.ok_or_else(|| {
                Fault::new(Code::Export, 0, format!("gt predicate for column {column} needs a threshold"))
            })?;
            Ok(Condition::greater(column, parse_threshold(value.trim(), column, original)?))
        }
        "null" | "explicit-null" | "is-null" | "tilde" | "~" => {
            if value.is_some_and(|value| !value.trim().is_empty()) {
                return Err(Fault::new(Code::Export, 0, format!("null predicate for column {column} takes no value")));
            }
            Ok(Condition::explicit_null(column))
        }
        "absent" | "missing" | "unprovided" | "not-provided" | "dash" | "-" => {
            if value.is_some_and(|value| !value.trim().is_empty()) {
                return Err(Fault::new(Code::Export, 0, format!("absent predicate for column {column} takes no value")));
            }
            Ok(Condition::absent(column))
        }
        other => Err(Fault::new(
            Code::Export,
            0,
            format!("unknown filter predicate {other:?} for column {column}; use >value, null, or absent"),
        )),
    }
}

/// Payload after the column colon: either `gt:100000` style or the shorthand
/// `100000` meaning `>100000`.
fn parse_colon_payload(column: u16, payload: &str, original: &str) -> Result<Condition> {
    let payload = payload.trim();
    if payload
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_digit() || c == '-')
        && payload.bytes().all(|b| b.is_ascii_digit() || b == b'-')
    {
        if let Ok(threshold) = payload.parse::<i64>() {
            return Ok(Condition::greater(column, threshold));
        }
    }
    parse_predicate_keyword(column, payload, original)
}

/// Direct keyword glued to the column id, e.g. `7gt100000` or `2null`.
fn parse_keyword_direct(column: u16, rest: &str, original: &str) -> Result<Condition> {
    let lowered = rest.to_ascii_lowercase();
    for keyword in [
        "greater-than",
        "greater",
        "gt",
        "explicit-null",
        "is-null",
        "null",
        "unprovided",
        "not-provided",
        "absent",
        "missing",
    ] {
        if let Some(tail) = lowered.strip_prefix(keyword) {
            match keyword {
                "gt" | "greater" | "greater-than" => {
                    let tail = tail.trim_start_matches(|c: char| matches!(c, ':' | '=' | '>'));
                    return Ok(Condition::greater(
                        column,
                        parse_threshold(tail, column, original)?,
                    ));
                }
                _ => {
                    if !tail.is_empty() {
                        return Err(Fault::new(
                            Code::Export,
                            0,
                            format!(
                                "filter condition {original:?} has trailing data after {keyword}"
                            ),
                        ));
                    }
                    return Ok(if matches!(keyword, "null" | "explicit-null" | "is-null") {
                        Condition::explicit_null(column)
                    } else {
                        Condition::absent(column)
                    });
                }
            }
        }
    }
    Err(Fault::new(
        Code::Export,
        0,
        format!("filter condition {original:?} is not one of >value, ~/null, or -/absent"),
    ))
}

/// Parse the canonical descriptor stored in an exchange (`and\t7>100000,2~`).
pub fn parse_descriptor(combine_text: &str, spec: &str, offset: u64) -> Result<Filter> {
    let combine = Combine::parse_at(combine_text, offset)?;
    let conditions = Filter::parse_spec(spec)?;
    Ok(Filter {
        conditions,
        combine,
    })
}

/// Build a column-id -> wide-row-position map from a batch's column list.
/// Repeated projection IDs map to their first slot; duplicate slots carry
/// identical cells by construction and exchange validation.
pub fn position_map(columns: &[u16]) -> BTreeMap<u16, usize> {
    let mut positions = BTreeMap::new();
    for (position, &id) in columns.iter().enumerate() {
        positions.entry(id).or_insert(position);
    }
    positions
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_required_condition_shapes() {
        let conditions = Filter::parse_spec("7>100000,2~,19-").unwrap();
        assert_eq!(
            conditions,
            vec![
                Condition::greater(7, 100000),
                Condition::explicit_null(2),
                Condition::absent(19),
            ]
        );
        assert_eq!(conditions[0].canonical(), "7>100000");
        assert_eq!(conditions[1].canonical(), "2~");
        assert_eq!(conditions[2].canonical(), "19-");
    }

    #[test]
    fn accepts_keyword_and_colon_aliases_and_negative_thresholds() {
        assert_eq!(
            Filter::parse_spec("7:gt:-5").unwrap(),
            vec![Condition::greater(7, -5)]
        );
        assert_eq!(
            Filter::parse_spec("7=>-5").unwrap(),
            vec![Condition::greater(7, -5)]
        );
        assert_eq!(
            Filter::parse_spec("7:100").unwrap(),
            vec![Condition::greater(7, 100)]
        );
        assert_eq!(
            Filter::parse_spec("2:null").unwrap(),
            vec![Condition::explicit_null(2)]
        );
        assert_eq!(
            Filter::parse_spec("19=missing").unwrap(),
            vec![Condition::absent(19)]
        );
        assert_eq!(
            Filter::parse_spec("7gt100").unwrap(),
            vec![Condition::greater(7, 100)]
        );
        assert_eq!(
            Filter::parse_spec(" 7 > 100 , 2 ~ ").unwrap(),
            vec![Condition::greater(7, 100), Condition::explicit_null(2)]
        );
    }

    #[test]
    fn predicates_match_three_cell_states() {
        assert!(Condition::greater(7, 100).test(Cell::Value(101)));
        assert!(!Condition::greater(7, 100).test(Cell::Value(100)));
        assert!(!Condition::greater(7, 100).test(Cell::Null));
        assert!(!Condition::greater(7, 100).test(Cell::Absent));
        assert!(Condition::explicit_null(2).test(Cell::Null));
        assert!(!Condition::explicit_null(2).test(Cell::Absent));
        assert!(Condition::absent(19).test(Cell::Absent));
        assert!(!Condition::absent(19).test(Cell::Null));
    }

    #[test]
    fn and_or_combine_outcomes() {
        let row = [Cell::Value(10), Cell::Null, Cell::Absent];
        let positions = BTreeMap::from([(7, 0), (2, 1), (19, 2)]);
        let both =
            Filter::intersection(vec![Condition::greater(7, 5), Condition::explicit_null(2)]);
        assert!(both.evaluate(&row, &positions));
        let neither = Filter::intersection(vec![
            Condition::greater(7, 100),
            Condition::explicit_null(2),
        ]);
        assert!(!neither.evaluate(&row, &positions));
        let any = Filter::union(vec![
            Condition::greater(7, 100),
            Condition::explicit_null(2),
        ]);
        assert!(any.evaluate(&row, &positions));
    }

    #[test]
    fn rejects_malformed_conditions() {
        assert!(Filter::parse_spec("").is_err());
        assert!(Filter::parse_spec(">5").is_err());
        assert!(Filter::parse_spec("0>5").is_err());
        assert!(Filter::parse_spec("7>").is_err());
        assert!(Filter::parse_spec("7>x").is_err());
        assert!(Filter::parse_spec("7-5").is_err());
        assert!(Combine::parse("xor").is_err());
    }
}
