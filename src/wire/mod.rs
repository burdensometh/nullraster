mod cursor;
mod frame;
mod incremental;
mod trailer;

pub use cursor::{put_i64, put_uvar, Cursor};
pub use frame::{crc32, make_header, Frame, FrameHeader, FrameKind, FRAME_HEADER};
pub use incremental::FrameDecoder;
pub use trailer::{Trailer, TRAILER_LEN};

use std::fmt;
use std::io;

pub const MAGIC: [u8; 8] = *b"NULLRAS\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V1,
    V2,
    V3,
}

impl Version {
    pub fn from_byte(byte: u8, offset: u64) -> Result<Self> {
        match byte {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            3 => Ok(Self::V3),
            _ => Err(Fault::new(Code::Version, offset, "unknown archive version")),
        }
    }

    pub fn byte(self) -> u8 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
            Self::V3 => 3,
        }
    }

    pub fn is_fixed_point(self) -> bool {
        matches!(self, Self::V3)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    Io,
    Magic,
    Version,
    Truncated,
    Trailing,
    Header,
    Checksum,
    Limit,
    Schema,
    Interval,
    Column,
    Duplicate,
    Run,
    Integer,
    Scale,
    Index,
    State,
    Export,
}

impl Code {
    pub fn name(self) -> &'static str {
        match self {
            Self::Io => "io",
            Self::Magic => "magic",
            Self::Version => "version",
            Self::Truncated => "truncated",
            Self::Trailing => "trailing",
            Self::Header => "header",
            Self::Checksum => "checksum",
            Self::Limit => "limit",
            Self::Schema => "schema",
            Self::Interval => "interval",
            Self::Column => "column",
            Self::Duplicate => "duplicate",
            Self::Run => "run",
            Self::Integer => "integer",
            Self::Scale => "scale",
            Self::Index => "index",
            Self::State => "state",
            Self::Export => "export",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "io" => Self::Io,
            "magic" => Self::Magic,
            "version" => Self::Version,
            "truncated" => Self::Truncated,
            "trailing" => Self::Trailing,
            "header" => Self::Header,
            "checksum" => Self::Checksum,
            "limit" => Self::Limit,
            "schema" => Self::Schema,
            "interval" => Self::Interval,
            "column" => Self::Column,
            "duplicate" => Self::Duplicate,
            "run" => Self::Run,
            "integer" => Self::Integer,
            "scale" => Self::Scale,
            "index" => Self::Index,
            "state" => Self::State,
            "export" => Self::Export,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fault {
    pub code: Code,
    pub offset: u64,
    pub detail: String,
}

impl Fault {
    pub fn new(code: Code, offset: u64, detail: impl Into<String>) -> Self {
        Self {
            code,
            offset,
            detail: detail.into(),
        }
    }

    pub fn io(error: io::Error, offset: u64) -> Self {
        let code = match error.kind() {
            io::ErrorKind::UnexpectedEof => Code::Truncated,
            _ => Code::Io,
        };
        Self::new(code, offset, error.to_string())
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(output, "{}@{} {}", self.code.name(), self.offset, self.detail)
    }
}

impl std::error::Error for Fault {}

pub type Result<T> = std::result::Result<T, Fault>;

pub(crate) fn checked_end(offset: u64, length: usize) -> Result<u64> {
    offset.checked_add(length as u64)
        .ok_or_else(|| Fault::new(Code::Limit, offset, "physical offset overflow"))
}

pub fn read_exact_at(reader: &mut impl io::Read, mut target: &mut [u8], offset: u64) -> Result<()> {
    let mut current = offset;
    while !target.is_empty() {
        match reader.read(target) {
            Ok(0) => return Err(Fault::new(Code::Truncated, current, "unexpected end of input")),
            Ok(len) => {
                current = checked_end(current, len)?;
                target = &mut target[len..];
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(Fault::io(error, current)),
        }
    }
    Ok(())
}
