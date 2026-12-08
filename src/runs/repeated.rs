use crate::meter::{Allocation, Limits};
use crate::rows::Cell;
use crate::wire::{put_i64, put_uvar, Code, Fault, Result, Version};

use super::{Codec, ColumnEncoding, Scale, State};

pub struct RepeatedColumn {
    states: Vec<u8>,
    values: Vec<u8>,
    state: Option<State>,
    state_count: u64,
    prior_raw: Option<i64>,
    codec: Codec,
    scale: Scale,
    limits: Limits,
    offset: u64,
}

impl RepeatedColumn {
    pub fn new(version: Version, scale: Scale, limits: Limits, offset: u64) -> Result<Self> {
        if version == Version::V1 && scale != Scale::UNIT {
            return Err(Fault::new(Code::Scale, offset, "version 1 uses unit scale"));
        }
        let codec = match version {
            Version::V1 => Codec::Fixed,
            Version::V2 | Version::V3 => Codec::Absolute,
        };
        Ok(Self {
            states: Vec::new(),
            values: Vec::new(),
            state: None,
            state_count: 0,
            prior_raw: None,
            codec,
            scale,
            limits,
            offset,
        })
    }

    pub fn prefer_deltas(mut self, segments: impl Iterator<Item = (Cell, u64)>) -> Result<Self> {
        if self.codec == Codec::Fixed {
            return Ok(self);
        }
        let mut absolute = 0usize;
        let mut delta = Some(0usize);
        let mut previous: Option<i64> = None;
        for (cell, count) in segments {
            let Some(value) = cell.number() else { continue };
            if count == 0 {
                continue;
            }
            let repeats = usize::try_from(count)
                .map_err(|_| Fault::new(
                    Code::Limit,
                    self.offset,
                    "repeat count exceeds addressable space",
                ))?;
            let raw = self.scale.inverse(value, self.offset)?;
            absolute = absolute.saturating_add(width(raw).saturating_mul(repeats));
            delta = delta.and_then(|len| {
                let first = match previous {
                    Some(last) => raw.checked_sub(last)?,
                    None => raw,
                };
                Some(len.saturating_add(width(first)).saturating_add(repeats - 1))
            });
            previous = Some(raw);
        }
        if delta.is_some_and(|size| size < absolute) {
            self.codec = Codec::Delta;
        }
        Ok(self)
    }

    pub fn append(&mut self, cell: Cell, count: u64) -> Result<()> {
        if count == 0 {
            return Err(Fault::new(Code::Run, self.offset, "cannot append an empty run"));
        }
        let state = State::of(cell);
        if self.state != Some(state) {
            self.flush()?;
            self.state = Some(state);
        }
        let length = self.state_count.checked_add(count)
            .ok_or_else(|| Fault::new(Code::Run, self.offset, "run length overflow"))?;
        if let Some(number) = cell.number() {
            self.append_values(number, count)?;
        }
        self.state_count = length;
        Ok(())
    }

    fn append_values(&mut self, number: i64, count: u64) -> Result<()> {
        let raw = self.scale.inverse(number, self.offset)?;
        let count = usize::try_from(count)
            .map_err(|_| Fault::new(
                Code::Limit,
                self.offset,
                "run length does not fit memory address",
            ))?;
        match self.codec {
            Codec::Fixed => {
                let bytes = raw.to_le_bytes();
                self.reserve_values(bytes.len(), count)?;
                for _ in 0..count {
                    self.values.extend_from_slice(&bytes);
                }
            }
            Codec::Absolute => {
                self.reserve_values(width(raw), count)?;
                for _ in 0..count {
                    put_i64(&mut self.values, raw);
                }
            }
            Codec::Delta => {
                let first = match self.prior_raw {
                    Some(previous) => raw.checked_sub(previous)
                        .ok_or_else(|| Fault::new(Code::Integer, self.offset, "delta out of range"))?,
                    None => raw,
                };
                let bytes = width(first).saturating_add(count - 1);
                self.reserve_values(bytes, 1)?;
                put_i64(&mut self.values, first);
                self.values.resize(self.values.len() + count - 1, 0);
            }
        }
        self.prior_raw = Some(raw);
        Ok(())
    }

    fn reserve_values(&mut self, width: usize, count: usize) -> Result<()> {
        let additional = width.checked_mul(count)
            .ok_or_else(|| Fault::new(Code::Limit, self.offset, "encoded repeat length overflows"))?;
        reserve(&self.limits, &mut self.values, additional, self.offset)
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(state) = self.state {
            let extra = 1 + unsigned_width(self.state_count);
            reserve(&self.limits, &mut self.states, extra, self.offset)?;
            self.states.push(state as u8);
            put_uvar(&mut self.states, self.state_count);
        }
        self.state_count = 0;
        Ok(())
    }

    pub fn finish(mut self) -> Result<ColumnEncoding> {
        self.flush()?;
        Ok(ColumnEncoding {
            codec: self.codec,
            scale: self.scale,
            states: self.states,
            values: self.values,
        })
    }
}

fn reserve(limits: &Limits, target: &mut Vec<u8>, additional: usize, offset: u64) -> Result<()> {
    let target_length = target.len().saturating_add(additional);
    limits.check(Allocation::Frame, target_length, offset)?;
    if target_length > target.capacity() {
        let capacity = target.capacity().max(16).saturating_mul(2).min(limits.frame_bytes);
        let next = capacity.max(target_length);
        limits.reserve(Allocation::Frame, target, next - target.len(), offset)?;
    }
    Ok(())
}

fn width(number: i64) -> usize {
    unsigned_width(((number as u64) << 1) ^ ((number >> 63) as u64))
}

fn unsigned_width(number: u64) -> usize {
    ((64 - number.leading_zeros()).max(1) as usize).div_ceil(7)
}
