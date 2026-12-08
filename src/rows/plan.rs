use std::collections::BTreeMap;

use crate::meter::{Allocation, Limits};
use crate::wire::{Code, Fault, Result};
use super::{RowSpan, Schema};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Query {
    pub range: Option<RowSpan>,
    pub columns: Option<Vec<u16>>,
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

    /// Number of distinct source columns feeding the output slots. Repeating a
    /// column in several output positions does not multiply the decode work.
    pub fn source_width(&self) -> usize {
        self.slots.len()
    }

    pub fn slots(&self, id: u16) -> &[usize] {
        self.slots.get(&id).map(Vec::as_slice).unwrap_or_default()
    }
}
