use std::io::BufRead;

use crate::meter::{Allocation, Limits};
use crate::wire::{checked_end, Code, Fault, Result};

pub(super) struct Lines<R> {
    reader: R,
    offset: u64,
    buffer: Vec<u8>,
    max_bytes: usize,
    pushed_start: Option<u64>,
}

pub(super) struct Line<'a> {
    pub text: &'a str,
    pub offset: u64,
}

impl<R: BufRead> Lines<R> {
    pub fn new(reader: R, limits: &Limits) -> Self {
        Self {
            reader,
            offset: 0,
            buffer: Vec::new(),
            max_bytes: limits.text_line_bytes,
            pushed_start: None,
        }
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Return a consumed record line for re-reading as the next record. Used
    /// when the manifest parser probes the first post-header record and finds
    /// it belongs to the event stream. The line's byte offset was already
    /// accounted when it was first read, so the replay does not advance
    /// [`Lines::offset`].
    pub fn push_back(&mut self, start: u64, line: String) {
        self.buffer = line.into_bytes();
        self.pushed_start = Some(start);
    }

    pub fn next_line(&mut self) -> Result<Option<Line<'_>>> {
        if let Some(start) = self.pushed_start.take() {
            let text = std::str::from_utf8(&self.buffer).map_err(|error| {
                Fault::new(Code::Export, start + error.valid_up_to() as u64, "invalid UTF-8 record")
            })?;
            return Ok(Some(Line { text, offset: start }));
        }
        self.buffer.clear();
        let start = self.offset;
        loop {
            let input = match self.reader.fill_buf() {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(Fault::io(error, self.offset)),
            };
            if input.is_empty() {
                if self.buffer.is_empty() {
                    return Ok(None);
                }
                return Err(Fault::new(Code::Truncated, self.offset, "text record lacks newline"));
            }
            let newline = input.iter().position(|&byte| byte == b'\n');
            let length = newline.map(|index| index + 1).unwrap_or(input.len());
            if self.buffer.len().saturating_add(length) > self.max_bytes {
                return Err(Fault::new(Code::Limit, start, "text record exceeds byte limit"));
            }
            self.buffer.try_reserve_exact(length)
                .map_err(|_| Fault::new(Code::Limit, start, "could not reserve text record"))?;
            self.buffer.extend_from_slice(&input[..length]);
            self.reader.consume(length);
            self.offset = checked_end(self.offset, length)?;
            if newline.is_some() {
                self.buffer.pop();
                if self.buffer.last() == Some(&b'\r') {
                    self.buffer.pop();
                }
                let text = std::str::from_utf8(&self.buffer).map_err(|error| {
                    Fault::new(Code::Export, start + error.valid_up_to() as u64, "invalid UTF-8 record")
                })?;
                return Ok(Some(Line { text, offset: start }));
            }
        }
    }
}

pub(super) struct Record<'a> {
    text: &'a str,
    fields: std::str::Split<'a, char>,
    position: u64,
    start: u64,
}

impl<'a> Record<'a> {
    pub fn new(line: Line<'a>) -> Self {
        Self {
            text: line.text,
            fields: line.text.split('\t'),
            position: line.offset,
            start: line.offset,
        }
    }

    /// The complete record line (without its newline).
    pub fn line(&self) -> &'a str {
        self.text
    }

    /// Byte offset where the record line started.
    pub fn start_offset(&self) -> u64 {
        self.start
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    pub fn raw(&mut self) -> Result<(&'a str, u64)> {
        let offset = self.position;
        let value = self.fields.next()
            .ok_or_else(|| Fault::new(Code::Export, offset, "record is missing a field"))?;
        self.position = checked_end(self.position, value.len().saturating_add(1))?;
        Ok((value, offset))
    }

    pub fn expect(&mut self, expected: &str) -> Result<()> {
        let (text, offset) = self.raw()?;
        if text != expected {
            return Err(Fault::new(Code::Export, offset, format!("expected {expected}")));
        }
        Ok(())
    }

    pub fn number<T>(&mut self) -> Result<T>
    where
        T: std::str::FromStr + ToString,
    {
        let (text, offset) = self.raw()?;
        decimal(text, offset)
    }

    pub fn at_end(&self) -> bool {
        self.fields.clone().next().is_none()
    }

    pub fn end(self) -> Result<()> {
        if !self.at_end() {
            return Err(Fault::new(Code::Export, self.position, "unexpected extra field"));
        }
        Ok(())
    }
}

pub(super) fn decimal<T>(text: &str, offset: u64) -> Result<T>
where
    T: std::str::FromStr + ToString,
{
    let number = text.parse::<T>()
        .map_err(|_| Fault::new(Code::Export, offset, "invalid integer field"))?;
    if number.to_string() != text {
        return Err(Fault::new(Code::Export, offset, "noncanonical integer field"));
    }
    Ok(number)
}

pub(super) fn emit(
    output: &mut impl std::io::Write,
    record: &str,
    position: &mut u64,
    limits: &Limits,
) -> Result<()> {
    limits.check(Allocation::TextLine, record.len().saturating_add(1), *position)?;
    let end = checked_end(*position, record.len().saturating_add(1))?;
    output.write_all(record.as_bytes()).map_err(|error| Fault::io(error, *position))?;
    output.write_all(b"\n").map_err(|error| Fault::io(error, end - 1))?;
    *position = end;
    Ok(())
}
