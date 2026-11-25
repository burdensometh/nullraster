use crate::meter::{Allocation, Limits};
use crate::wire::{Code, Cursor, Fault, Result, Version};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub id: u16,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema {
    pub version: Version,
    columns: Vec<Column>,
    positions: BTreeMap<u16, usize>,
}

fn validate_name(name: &str, offset: u64) -> Result<()> {
    let valid = !name.is_empty() && name.len() <= 48
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'));
    if !valid {
        return Err(Fault::new(Code::Schema, offset, "column name must use 1–48 ASCII identifier bytes"));
    }
    Ok(())
}

impl Schema {
    pub fn new(version: Version, columns: Vec<Column>, limits: &Limits) -> Result<Self> {
        Self::with_offsets(version, columns, &[], limits, 0)
    }

    fn with_offsets(
        version: Version,
        columns: Vec<Column>,
        offsets: &[u64],
        limits: &Limits,
        fallback: u64,
    ) -> Result<Self> {
        limits.check(Allocation::Schema, columns.len(), fallback)?;
        if columns.is_empty() {
            return Err(Fault::new(Code::Schema, fallback, "schema must contain columns"));
        }
        if columns.len() > usize::from(u16::MAX) {
            return Err(Fault::new(Code::Limit, fallback, "schema count exceeds format"));
        }
        let mut positions = BTreeMap::new();
        let mut names = BTreeSet::new();
        for (index, column) in columns.iter().enumerate() {
            let offset = offsets.get(index).copied().unwrap_or(fallback);
            if column.id == 0 {
                return Err(Fault::new(Code::Schema, offset, "column ID zero is reserved"));
            }
            if positions.insert(column.id, index).is_some() {
                return Err(Fault::new(Code::Duplicate, offset, "duplicate schema column ID"));
            }
            validate_name(&column.name, offset + 3)?;
            if !names.insert(column.name.as_str()) {
                return Err(Fault::new(Code::Duplicate, offset + 3, "duplicate schema column name"));
            }
        }
        Ok(Self { version, columns, positions })
    }

    pub fn decode(bytes: &[u8], offset: u64, limits: &Limits) -> Result<Self> {
        let mut reader = Cursor::new(bytes, offset)?;
        let version = Version::from_byte(reader.u8()?, offset)?;
        reader.zero(1, Code::Schema)?;
        let count = usize::from(reader.u16()?);
        limits.check(Allocation::Schema, count, offset + 2)?;
        if count > reader.remaining() / 3 {
            return Err(Fault::new(Code::Truncated, reader.offset(), "schema count exceeds frame"));
        }
        let mut columns = Vec::new();
        let mut offsets = Vec::new();
        limits.reserve(Allocation::Schema, &mut columns, count, offset + 2)?;
        limits.reserve(Allocation::Schema, &mut offsets, count, offset + 2)?;
        for _ in 0..count {
            offsets.push(reader.offset());
            let id = reader.u16()?;
            let length = usize::from(reader.u8()?);
            let name_offset = reader.offset();
            let name = std::str::from_utf8(reader.bytes(length)?)
                .map_err(|_| Fault::new(Code::Schema, name_offset, "identifier is invalid UTF-8"))?;
            validate_name(name, name_offset)?;
            columns.push(Column { id, name: name.to_owned() });
        }
        reader.end()?;
        Self::with_offsets(version, columns, &offsets, limits, offset)
    }

    pub fn encode(&self, limits: &Limits) -> Result<Vec<u8>> {
        limits.check(Allocation::Schema, self.columns.len(), 0)?;
        let size = self.columns.iter().fold(4usize, |len, column| len + 3 + column.name.len());
        let mut payload = Vec::new();
        limits.reserve(Allocation::Frame, &mut payload, size, 0)?;
        payload.push(self.version.byte());
        payload.push(0);
        payload.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        for column in &self.columns {
            payload.extend_from_slice(&column.id.to_le_bytes());
            payload.push(column.name.len() as u8);
            payload.extend_from_slice(column.name.as_bytes());
        }
        Ok(payload)
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    pub fn position(&self, id: u16) -> Option<usize> {
        self.positions.get(&id).copied()
    }

    pub fn column(&self, id: u16) -> Option<&Column> {
        self.position(id).map(|position| &self.columns[position])
    }
}
