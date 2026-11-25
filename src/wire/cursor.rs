use super::{checked_end, Code, Fault, Result};

#[derive(Clone, Copy, Debug)]
pub struct Cursor<'a> {
    input: &'a [u8],
    base: u64,
    position: usize,
}

impl<'a> Cursor<'a> {
    pub fn new(input: &'a [u8], base: u64) -> Result<Self> {
        checked_end(base, input.len())?;
        Ok(Self {
            input,
            base,
            position: 0,
        })
    }

    pub fn offset(&self) -> u64 {
        self.base + self.position as u64
    }

    pub fn remaining(&self) -> usize {
        self.input.len() - self.position
    }

    pub fn bytes(&mut self, length: usize) -> Result<&'a [u8]> {
        if length > self.remaining() {
            return Err(Fault::new(
                Code::Truncated,
                self.base + self.input.len() as u64,
                "field crosses the end of its section",
            ));
        }
        let start = self.position;
        self.position += length;
        Ok(&self.input[start..self.position])
    }

    pub fn section(&mut self, length: usize) -> Result<Self> {
        let offset = self.offset();
        let section = self.bytes(length)?;
        Self::new(section, offset)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut data = [0; N];
        data.copy_from_slice(self.bytes(N)?);
        Ok(data)
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    pub fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.array()?))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }

    pub fn uvar(&mut self) -> Result<u64> {
        let mut value = 0;
        for index in 0..10 {
            let position = self.offset();
            let byte = self.u8()?;
            if index == 9 && byte > 1 {
                return Err(Fault::new(Code::Integer, position, "varint exceeds 64 bits"));
            }
            value |= u64::from(byte & 127) << (index * 7);
            if byte & 128 == 0 {
                if index > 0 && byte == 0 {
                    return Err(Fault::new(Code::Integer, position, "nonminimal varint"));
                }
                return Ok(value);
            }
        }
        Err(Fault::new(Code::Integer, self.offset(), "unterminated varint"))
    }

    pub fn ivar(&mut self) -> Result<i64> {
        let value = self.uvar()?;
        Ok((value >> 1) as i64 ^ -((value & 1) as i64))
    }

    pub fn zero(&mut self, length: usize, code: Code) -> Result<()> {
        let start = self.offset();
        if let Some(index) = self.bytes(length)?.iter().position(|&byte| byte != 0) {
            return Err(Fault::new(code, start + index as u64, "reserved byte is nonzero"));
        }
        Ok(())
    }

    pub fn end(self) -> Result<()> {
        if self.remaining() > 0 {
            return Err(Fault::new(Code::Trailing, self.offset(), "unconsumed section data"));
        }
        Ok(())
    }
}

pub fn put_uvar(output: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        output.push((value as u8) | 128);
        value >>= 7;
    }
    output.push(value as u8);
}

pub fn put_i64(output: &mut Vec<u8>, value: i64) {
    put_uvar(output, ((value as u64) << 1) ^ ((value >> 63) as u64));
}
