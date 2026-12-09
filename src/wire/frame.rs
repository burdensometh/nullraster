use super::{checked_end, Code, Cursor, Fault, Result};

pub const FRAME_HEADER: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    Schema = 1,
    Group = 2,
    Index = 3,
    /// Merge lineage catalog: one per merged archive, placed between the
    /// last group frame and the index frame. Ignored by ordinary readers
    /// that only need row events.
    Provenance = 4,
}

impl FrameKind {
    fn parse(byte: u8, offset: u64) -> Result<Self> {
        match byte {
            1 => Ok(Self::Schema),
            2 => Ok(Self::Group),
            3 => Ok(Self::Index),
            4 => Ok(Self::Provenance),
            _ => Err(Fault::new(Code::Header, offset, "unknown frame kind")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub offset: u64,
    pub kind: FrameKind,
    pub length: usize,
    pub checksum: u32,
    pub payload_offset: u64,
    pub end: u64,
}

impl FrameHeader {
    pub fn parse(bytes: &[u8; FRAME_HEADER], offset: u64) -> Result<Self> {
        let mut cursor = Cursor::new(bytes, offset)?;
        let tag = cursor.u8()?;
        cursor.zero(3, Code::Header)?;
        let length = cursor.u32()? as usize;
        let checksum = cursor.u32()?;
        if cursor.u32()? != crc32(&bytes[..12]) {
            return Err(Fault::new(Code::Header, offset + 12, "header CRC mismatch"));
        }
        let kind = FrameKind::parse(tag, offset)?;
        let payload_offset = cursor.offset();
        let end = checked_end(payload_offset, length)?;
        Ok(Self {
            offset,
            kind,
            length,
            checksum,
            payload_offset,
            end,
        })
    }

    pub fn enforce(self, max_bytes: usize) -> Result<Self> {
        if self.length > max_bytes {
            return Err(Fault::new(
                Code::Limit,
                self.offset + 4,
                "frame exceeds configured byte limit",
            ));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct Frame {
    pub header: FrameHeader,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn verify(&self) -> Result<()> {
        if self.payload.len() != self.header.length {
            return Err(Fault::new(
                Code::Truncated,
                self.header.payload_offset,
                "frame payload size mismatch",
            ));
        }
        if crc32(&self.payload) != self.header.checksum {
            return Err(Fault::new(
                Code::Checksum,
                self.header.offset + 8,
                "payload CRC mismatch",
            ));
        }
        Ok(())
    }
}

pub fn crc32(input: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in input {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & (0u32.wrapping_sub(crc & 1)));
        }
    }
    !crc
}

pub fn make_header(kind: FrameKind, payload: &[u8], offset: u64) -> Result<[u8; FRAME_HEADER]> {
    let length = u32::try_from(payload.len())
        .map_err(|_| Fault::new(Code::Limit, offset, "payload length exceeds format"))?;
    checked_end(checked_end(offset, FRAME_HEADER)?, payload.len())?;
    let mut bytes = [0; FRAME_HEADER];
    bytes[0] = kind as u8;
    bytes[4..8].copy_from_slice(&length.to_le_bytes());
    bytes[8..12].copy_from_slice(&crc32(payload).to_le_bytes());
    let header_crc = crc32(&bytes[..12]);
    bytes[12..].copy_from_slice(&header_crc.to_le_bytes());
    Ok(bytes)
}
