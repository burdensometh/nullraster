use super::{Work, WorkKind};
use crate::wire::{Code, Fault, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Allocation {
    Frame,
    Schema,
    Index,
    Columns,
    RowCells,
    TextLine,
}

impl Allocation {
    fn label(self) -> &'static str {
        match self {
            Self::Frame => "frame payload",
            Self::Schema => "schema columns",
            Self::Index => "index entries",
            Self::Columns => "group columns",
            Self::RowCells => "row cells",
            Self::TextLine => "text record",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    pub frame_bytes: usize,
    pub columns: usize,
    pub group_rows: usize,
    pub cells: usize,
    pub groups: usize,
    pub text_line_bytes: usize,
    pub work: u64,
    pub working_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            frame_bytes: 8 * 1024 * 1024,
            columns: 256,
            group_rows: 256 * 1024,
            cells: 2 * 1024 * 1024,
            groups: 65536,
            text_line_bytes: 64 * 1024,
            work: 1 << 32,
            working_bytes: 64 * 1024 * 1024,
        }
    }
}

impl Limits {
    pub fn check(&self, kind: Allocation, count: usize, offset: u64) -> Result<()> {
        let limit = match kind {
            Allocation::Frame => self.frame_bytes,
            Allocation::Schema | Allocation::Columns => self.columns,
            Allocation::Index => self.groups,
            Allocation::RowCells => self.cells,
            Allocation::TextLine => self.text_line_bytes,
        };
        if count > limit {
            return Err(Fault::new(
                Code::Limit,
                offset,
                format!("{} requires {count}, limit is {limit}", kind.label()),
            ));
        }
        Ok(())
    }

    pub fn check_rows(&self, count: usize, offset: u64) -> Result<()> {
        if count > self.group_rows {
            return Err(Fault::new(
                Code::Limit,
                offset,
                format!("group requires {count} rows, limit is {}", self.group_rows),
            ));
        }
        Ok(())
    }

    pub fn cell_count(&self, rows: usize, columns: usize, offset: u64) -> Result<usize> {
        let count = rows.checked_mul(columns)
            .ok_or_else(|| Fault::new(Code::Limit, offset, "cell count overflow"))?;
        self.check(Allocation::RowCells, count, offset)?;
        Ok(count)
    }

    pub fn reserve<T>(&self, kind: Allocation, target: &mut Vec<T>, add: usize, offset: u64) -> Result<()> {
        let next = target.len().checked_add(add)
            .ok_or_else(|| Fault::new(Code::Limit, offset, "allocation size overflow"))?;
        self.check(kind, next, offset)?;
        target.try_reserve_exact(add)
            .map_err(|_| Fault::new(Code::Limit, offset, format!("could not reserve {}", kind.label())))
    }
}

#[derive(Clone, Debug)]
pub struct Budget {
    limit: u64,
    used: u64,
    work: Work,
}

impl Budget {
    pub fn new(limit: u64) -> Self {
        Self { limit, used: 0, work: Work::default() }
    }

    pub fn used(&self) -> u64 {
        self.used
    }

    pub fn remaining(&self) -> u64 {
        self.limit - self.used
    }

    pub fn observations(&self) -> &Work {
        &self.work
    }

    pub fn charge(&mut self, kind: WorkKind, cost: u64, offset: u64) -> Result<()> {
        if cost > self.remaining() {
            return Err(Fault::new(Code::Limit, offset, "decode work quota exhausted"));
        }
        self.used += cost;
        self.work.add(kind, cost);
        Ok(())
    }
}
