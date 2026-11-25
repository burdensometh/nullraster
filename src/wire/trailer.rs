use super::{crc32, Code, Cursor, Fault, Result};

const MARKER: &[u8; 4] = b"NRTX";
pub const TRAILER_LEN: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trailer {
    pub index_offset: u64,
    pub index_span: u32,
}

impl Trailer {
    pub fn encode(self) -> [u8; TRAILER_LEN] {
        let mut data = [0; TRAILER_LEN];
        data[..4].copy_from_slice(MARKER);
        data[4..12].copy_from_slice(&self.index_offset.to_le_bytes());
        data[12..16].copy_from_slice(&self.index_span.to_le_bytes());
        let crc = crc32(&data[..16]);
        data[16..].copy_from_slice(&crc.to_le_bytes());
        data
    }

    pub fn decode(data: &[u8; TRAILER_LEN], offset: u64) -> Result<Self> {
        let mut cursor = Cursor::new(data, offset)?;
        if cursor.bytes(4)? != MARKER {
            return Err(Fault::new(Code::Index, offset, "footer marker missing"));
        }
        let index_offset = cursor.u64()?;
        let index_span = cursor.u32()?;
        if cursor.u32()? != crc32(&data[..16]) {
            return Err(Fault::new(Code::Index, offset + 16, "footer CRC mismatch"));
        }
        if index_offset.checked_add(u64::from(index_span)) != Some(offset) {
            return Err(Fault::new(Code::Index, offset + 4, "index span does not end at footer"));
        }
        Ok(Self {
            index_offset,
            index_span,
        })
    }
}
