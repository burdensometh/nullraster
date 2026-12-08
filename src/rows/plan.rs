use std::collections::BTreeMap;

use crate::meter::{Allocation, Limits};
use crate::wire::{Code, Fault, Result};
use super::{Filter, RowSpan, Schema};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Query {
    pub range: Option<RowSpan>,
    pub columns: Option<Vec<u16>>,
    /// Optional row filter. Conditions may reference columns outside
    /// `columns`; those columns are decoded for evaluation but never appear
    /// in the exported projection unless they are also listed in `columns`.
    pub filter: Option<Filter>,
}

impl Query {
    pub fn window(&self, rows: RowSpan) -> Option<RowSpan> {
        match self.range {
            Some(range) => rows.intersection(range),
            None => Some(rows),
        }
    }

    pub fn compile(&self, schema: &Schema, limits: &Limits) -> Result<Projection> {
        let ids = match &self.columns {
            Some(ids) => {
                limits.check(Allocation::Columns, ids.len(), 0)?;
                ids.clone()
            }
            None => schema.columns().iter().map(|column| column.id).collect(),
        };
        Projection::new(ids, schema, limits)
    }

    /// Compile the projection actually decoded from an archive. The output
    /// projection is the requested column order (the exchange manifest); the
    /// wide projection additionally carries every filter-only column so the
    /// reader can evaluate predicates without exporting those columns.
    pub fn decode_plan(&self, schema: &Schema, limits: &Limits) -> Result<DecodePlan> {
        let output = self.compile(schema, limits)?;
        let filter = self.filter.as_ref().filter(|filter| !filter.is_empty());
        let Some(filter) = filter else {
            return Ok(DecodePlan { output: output.clone(), wide: output, filter: None });
        };
        filter.validate(schema, limits)?;
        let mut extra = Vec::new();
        for condition in &filter.conditions {
            if output.slots(condition.column).is_empty() && !extra.contains(&condition.column) {
                extra.push(condition.column);
            }
        }
        let mut ids = output.ids().to_vec();
        ids.extend(extra.iter().copied());
        let wide = Projection::new(ids, schema, limits)?;
        Ok(DecodePlan { output, wide, filter: Some(filter.clone()) })
    }
}

/// The two-level projection used while reading: `output` is what the exchange
/// manifest advertises; `wide` is what each group decoder materializes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodePlan {
    pub output: Projection,
    pub wide: Projection,
    pub filter: Option<Filter>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    ids: Vec<u16>,
    slots: BTreeMap<u16, Vec<usize>>,
}

impl Projection {
    pub fn new(ids: Vec<u16>, schema: &Schema, limits: &Limits) -> Result<Self> {
        limits.check(Allocation::Columns, ids.len(), 0)?;
        let mut slots: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
        for (position, &id) in ids.iter().enumerate() {
            if schema.position(id).is_none() {
                return Err(Fault::new(Code::Column, 0, format!("unknown selection column {id}")));
            }
            slots.entry(id).or_default().push(position);
        }
        Ok(Self { ids, slots })
    }

    pub fn ids(&self) -> &[u16] {
        &self.ids
    }

    pub fn width(&self) -> usize {
        self.ids.len()
    }

    pub fn slots(&self, id: u16) -> &[usize] {
        self.slots.get(&id).map(Vec::as_slice).unwrap_or_default()
    }
}
