use super::{checked_end, Code, Fault, Frame, FrameHeader, FrameKind, Result, FRAME_HEADER};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    NeedPrefix,
    Keep,
    Skip,
}

#[derive(Debug)]
pub struct FrameDecoder {
    max_bytes: usize,
    fixed: [u8; FRAME_HEADER],
    fixed_len: usize,
    header: Option<FrameHeader>,
    received: usize,
    payload: Vec<u8>,
    decision: Decision,
    peak: usize,
    failed: bool,
}

impl FrameDecoder {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            fixed: [0; FRAME_HEADER],
            fixed_len: 0,
            header: None,
            received: 0,
            payload: Vec::new(),
            decision: Decision::NeedPrefix,
            peak: 0,
            failed: false,
        }
    }

    pub fn is_between_frames(&self) -> bool {
        self.fixed_len == 0
    }

    pub fn buffered_bytes(&self) -> usize {
        self.fixed_len + self.payload.len()
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak
    }

    pub fn push(&mut self, input: &mut &[u8], position: &mut u64) -> Result<Option<Frame>> {
        Ok(self.advance(input, position, None, |_, _| Ok(true))?.map(|(frame, _)| frame))
    }

    // The selector only runs for Group frames. Rejected payloads retain the
    // prefix and consume the rest without allocating a body.
    pub fn push_selective(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        group_prefix: usize,
        decide: impl FnOnce(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<Option<(Frame, bool)>> {
        self.advance(input, position, Some(group_prefix), decide)
    }

    fn advance(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        group_prefix: Option<usize>,
        decide: impl FnOnce(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<Option<(Frame, bool)>> {
        if self.failed {
            return Err(Fault::new(Code::State, *position, "frame decoder requires fresh input"));
        }
        let result = self.next(input, position, group_prefix, decide);
        if result.is_err() {
            self.failed = true;
        }
        self.peak = self.peak.max(self.buffered_bytes());
        result
    }

    fn next(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        group_prefix: Option<usize>,
        decide: impl FnOnce(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<Option<(Frame, bool)>> {
        if self.header.is_none() {
            self.take_header(input, position)?;
        }
        let Some(header) = self.header else {
            return Ok(None);
        };
        if self.decision == Decision::NeedPrefix {
            let keep = match group_prefix {
                Some(length) if header.kind == FrameKind::Group => {
                    if length > header.length {
                        return Err(Fault::new(Code::Truncated, header.end, "group prefix is truncated"));
                    }
                    self.read_payload(input, position, length, true)?;
                    if self.received < length {
                        return Ok(None);
                    }
                    decide(header, &self.payload)?
                }
                _ => true,
            };
            self.decision = if keep {
                header.enforce(self.max_bytes)?;
                self.payload.try_reserve_exact(header.length - self.payload.len())
                    .map_err(|_| Fault::new(
                        Code::Limit,
                        header.offset + 4,
                        "frame allocation unavailable",
                    ))?;
                Decision::Keep
            } else {
                Decision::Skip
            };
        }
        let keep = self.decision == Decision::Keep;
        self.read_payload(input, position, header.length, keep)?;
        if self.received < header.length {
            return Ok(None);
        }
        self.peak = self.peak.max(self.buffered_bytes());
        self.received = 0;
        self.fixed_len = 0;
        self.header = None;
        self.decision = Decision::NeedPrefix;
        Ok(Some((Frame {
            header,
            payload: std::mem::take(&mut self.payload),
        }, keep)))
    }

    fn take_header(&mut self, input: &mut &[u8], position: &mut u64) -> Result<()> {
        let length = input.len().min(FRAME_HEADER - self.fixed_len);
        let end = self.fixed_len + length;
        self.fixed[self.fixed_len..end].copy_from_slice(&input[..length]);
        self.fixed_len = end;
        advance(input, position, length)?;
        if end == FRAME_HEADER {
            let offset = *position - FRAME_HEADER as u64;
            self.header = Some(FrameHeader::parse(&self.fixed, offset)?);
        }
        Ok(())
    }

    fn read_payload(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        target: usize,
        keep: bool,
    ) -> Result<()> {
        let length = input.len().min(target.saturating_sub(self.received));
        if keep {
            self.payload.try_reserve_exact(length)
                .map_err(|_| Fault::new(Code::Limit, *position, "could not reserve span buffer"))?;
            self.payload.extend_from_slice(&input[..length]);
        }
        self.received += length;
        advance(input, position, length)
    }
}

fn advance(input: &mut &[u8], position: &mut u64, used: usize) -> Result<()> {
    *input = &input[used..];
    *position = checked_end(*position, used)?;
    Ok(())
}
