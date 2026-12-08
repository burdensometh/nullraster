mod encode;
mod read;
mod repeated;

pub use encode::{encode_column, ColumnEncoding};
pub(crate) use repeated::RepeatedColumn;
pub use read::{ColumnReader, Run, RunReader, State, ValueReader};

use crate::wire::{Code, Fault, Result, Version};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    Fixed = 0,
    Absolute = 1,
    Delta = 2,
}

impl Codec {
    pub fn decode(value: u8, version: Version, offset: u64) -> Result<Self> {
        match (value, version) {
            (0, Version::V1) => Ok(Self::Fixed),
            (1, Version::V2 | Version::V3) => Ok(Self::Absolute),
            (2, Version::V2 | Version::V3) => Ok(Self::Delta),
            _ => Err(Fault::new(Code::Column, offset, "numeric codec is not defined for this version")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scale(i32);

impl Scale {
    pub const UNIT: Self = Self(1);

    pub fn factor(self) -> i32 {
        self.0
    }

    pub fn new(factor: i32, offset: u64) -> Result<Self> {
        if factor == 0 {
            return Err(Fault::new(Code::Scale, offset, "zero multiplier"));
        }
        Ok(Self(factor))
    }

    pub fn decode(flags: u8, factor: i32, version: Version, offset: u64) -> Result<Self> {
        match (flags, version) {
            (0, _) if factor == 0 => Ok(Self::UNIT),
            (1, Version::V2 | Version::V3) => Self::new(factor, offset + 1),
            (0, _) => Err(Fault::new(Code::Scale, offset + 1, "unadvertised multiplier")),
            _ => Err(Fault::new(Code::Scale, offset, "unsupported multiplier flags")),
        }
    }

    pub fn apply(self, raw: i64, offset: u64) -> Result<i64> {
        raw.checked_mul(i64::from(self.0))
            .ok_or_else(|| Fault::new(Code::Scale, offset, "scaled value exceeds signed range"))
    }

    pub fn inverse(self, logical: i64, offset: u64) -> Result<i64> {
        let factor = i64::from(self.0);
        let raw = logical.checked_div(factor)
            .ok_or_else(|| Fault::new(Code::Scale, offset, "unrepresentable raw value"))?;
        if raw.checked_mul(factor) != Some(logical) {
            return Err(Fault::new(Code::Scale, offset, "value is not exactly divisible by scale"));
        }
        Ok(raw)
    }

    pub fn wire_fields(self) -> (u8, i32) {
        if self == Self::UNIT {
            (0, 0)
        } else {
            (1, self.0)
        }
    }
}
