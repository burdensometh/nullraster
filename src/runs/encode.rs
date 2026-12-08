use super::{Codec, Scale, State};
use crate::meter::{Allocation, Limits};
use crate::rows::Cell;
use crate::wire::{put_i64, put_uvar, Code, Fault, Result, Version};

#[derive(Debug)]
pub struct ColumnEncoding {
    pub codec: Codec,
    pub scale: Scale,
    pub states: Vec<u8>,
    pub values: Vec<u8>,
}

fn flush_run(states: &mut Vec<u8>, state: State, length: u64) {
    states.push(state as u8);
    put_uvar(states, length);
}

fn signed_size(value: i64) -> usize {
    let encoded = ((value as u64) << 1) ^ ((value >> 63) as u64);
    ((64 - encoded.leading_zeros()).max(1) as usize).div_ceil(7)
}

fn choose_codec(
    cells: impl Iterator<Item = Cell>,
    version: Version,
    scale: Scale,
    offset: u64,
) -> Result<Codec> {
    if version == Version::V1 && scale != Scale::UNIT {
        return Err(Fault::new(Code::Scale, offset, "version 1 uses unit scale"));
    }
    let mut absolute = 0usize;
    let mut delta_size = Some(0usize);
    let mut previous: Option<i64> = None;
    for cell in cells {
        if let Some(logical) = cell.number() {
            let raw = scale.inverse(logical, offset)?;
            absolute = absolute.saturating_add(signed_size(raw));
            delta_size = delta_size.and_then(|count| {
                let delta = match previous {
                    Some(prior) => raw.checked_sub(prior)?,
                    None => raw,
                };
                Some(count.saturating_add(signed_size(delta)))
            });
            previous = Some(raw);
        }
    }
    match version {
        Version::V1 => Ok(Codec::Fixed),
        Version::V2 | Version::V3 if delta_size.is_some_and(|delta| delta < absolute) => Ok(Codec::Delta),
        Version::V2 | Version::V3 => Ok(Codec::Absolute),
    }
}

pub fn encode_column<I>(
    cells: I,
    scale: Scale,
    version: Version,
    limits: &Limits,
    offset: u64,
) -> Result<ColumnEncoding>
where
    I: Iterator<Item = Cell> + Clone,
{
    let codec = choose_codec(cells.clone(), version, scale, offset)?;
    let mut states = Vec::new();
    let mut values = Vec::new();
    let mut prior_state = None;
    let mut prior_raw = None;
    let mut len = 0u64;
    for cell in cells {
        let state = State::of(cell);
        if let Some(prior) = prior_state {
            if prior != state {
                limits.check(Allocation::Frame, states.len().saturating_add(1 + var_size(len)), offset)?;
                flush_run(&mut states, prior, len);
                len = 0;
            }
        }
        prior_state = Some(state);
        len += 1;
        if let Some(logical) = cell.number() {
            let raw = scale.inverse(logical, offset)?;
            match codec {
                Codec::Fixed => {
                    limits.check(Allocation::Frame, values.len().saturating_add(8), offset)?;
                    values.extend_from_slice(&raw.to_le_bytes());
                }
                Codec::Absolute | Codec::Delta => {
                    let token = match (codec, prior_raw) {
                        (Codec::Delta, Some(prior)) => raw.checked_sub(prior)
                            .ok_or_else(|| Fault::new(
                                Code::Integer,
                                offset,
                                "delta exceeds signed range",
                            ))?,
                        _ => raw,
                    };
                    limits.check(Allocation::Frame, values.len().saturating_add(signed_size(token)), offset)?;
                    put_i64(&mut values, token);
                }
            }
            prior_raw = Some(raw);
        }
    }
    if let Some(prior) = prior_state {
        limits.check(Allocation::Frame, states.len().saturating_add(1 + var_size(len)), offset)?;
        flush_run(&mut states, prior, len);
    }
    Ok(ColumnEncoding {
        codec,
        scale,
        states,
        values,
    })
}

fn var_size(number: u64) -> usize {
    ((64 - number.leading_zeros()).max(1) as usize).div_ceil(7)
}
