use std::mem::size_of;

use crate::rows::Cell;
use crate::wire::{Code, Fault, Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Footprint {
    pub frame: usize,
    pub cells: usize,
    pub line: usize,
}

impl Footprint {
    pub fn decode(frame: usize, cells: usize, offset: u64) -> Result<Self> {
        let cells = cells.checked_mul(size_of::<Cell>())
            .ok_or_else(|| Fault::new(
                Code::Limit,
                offset,
                "decoded cell memory size overflows",
            ))?;
        Ok(Self {
            frame,
            cells,
            line: 0,
        })
    }

    pub fn text(cells: usize, line: usize, offset: u64) -> Result<Self> {
        let footprint = Self::decode(0, cells, offset)?;
        Ok(Self {
            line,
            ..footprint
        })
    }

    pub fn bytes(self, offset: u64) -> Result<usize> {
        self.frame.checked_add(self.cells)
            .and_then(|bytes| bytes.checked_add(self.line))
            .ok_or_else(|| Fault::new(
                Code::Limit,
                offset,
                "decoder working set size overflows",
            ))
    }

    pub fn validate(self, maximum: usize, offset: u64) -> Result<usize> {
        let required = self.bytes(offset)?;
        if required > maximum {
            return Err(Fault::new(
                Code::Limit,
                offset,
                format!("decode buffers require {required} bytes, limit is {maximum}"),
            ));
        }
        Ok(required)
    }
}
