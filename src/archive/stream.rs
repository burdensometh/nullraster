use crate::meter::{Counter, Coverage, Evidence};
use crate::rows::{Event, GroupStamp, Schema, GROUP_PREFIX};
use crate::wire::{
    checked_end, Code, Fault, Frame, FrameDecoder, FrameKind, Result, Trailer, MAGIC, TRAILER_LEN,
};

use super::core::ReaderCore;
use super::{Entry, Index, Options};

#[derive(Debug)]
enum Phase {
    Magic(usize),
    Schema,
    Groups,
    Trailer {
        index_offset: u64,
        index_end: u64,
        bytes: [u8; TRAILER_LEN],
        used: usize,
    },
    Complete,
    Failed,
}

pub struct StreamReader {
    core: ReaderCore,
    phase: Phase,
    decoder: FrameDecoder,
    position: u64,
    observed: Option<Index>,
}

impl StreamReader {
    pub fn new(options: Options) -> Self {
        let maximum_payload = options.limits.frame_bytes.min(options.limits.working_bytes);
        let decoder = FrameDecoder::new(maximum_payload);
        Self {
            core: ReaderCore::new(options, Coverage::Stream),
            phase: Phase::Magic(0),
            decoder,
            position: 0,
            observed: None,
        }
    }

    pub fn schema(&self) -> Option<&Schema> {
        self.core.schema.as_ref()
    }

    pub fn evidence(&self) -> &Evidence {
        &self.core.evidence
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    pub fn buffered_bytes(&self) -> usize {
        match &self.phase {
            Phase::Magic(used) => *used,
            Phase::Trailer { used, .. } => *used,
            _ => self.decoder.buffered_bytes(),
        }
    }

    pub fn index(&self) -> Option<&Index> {
        self.observed.as_ref()
    }

    pub fn push(
        &mut self,
        input: &[u8],
        mut deliver: impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        self.push_records(input, |_, event| deliver(event))
    }

    pub fn push_records(
        &mut self,
        input: &[u8],
        mut deliver: impl FnMut(&Schema, Event) -> Result<()>,
    ) -> Result<()> {
        if matches!(self.phase, Phase::Failed) {
            return Err(Fault::new(
                Code::State,
                self.position,
                "stream cannot resume after a terminal error",
            ));
        }
        let result = self.consume(input, &mut deliver);
        if result.is_err() {
            self.phase = Phase::Failed;
        }
        result
    }

    fn consume(
        &mut self,
        mut input: &[u8],
        deliver: &mut impl FnMut(&Schema, Event) -> Result<()>,
    ) -> Result<()> {
        while !input.is_empty() {
            match &mut self.phase {
                Phase::Magic(used) => {
                    let len = input.len().min(MAGIC.len() - *used);
                    let expected = &MAGIC[*used..*used + len];
                    if let Some(bad) = expected.iter().zip(input).position(|(a, b)| a != b) {
                        self.position = checked_end(self.position, bad + 1)?;
                        self.core.physical(bad + 1);
                        return Err(Fault::new(
                            Code::Magic,
                            self.position - 1,
                            "archive magic mismatch",
                        ));
                    }
                    *used += len;
                    input = &input[len..];
                    self.position = checked_end(self.position, len)?;
                    self.core.physical(len);
                    if *used == MAGIC.len() {
                        self.phase = Phase::Schema;
                    }
                }
                Phase::Schema | Phase::Groups => {
                    let before = input.len();
                    let permit_skips = matches!(self.phase, Phase::Groups);
                    let query = &self.core.options.query;
                    let result = self.decoder.push_selective(
                        &mut input,
                        &mut self.position,
                        GROUP_PREFIX,
                        |header, prefix| {
                            if !permit_skips {
                                return Err(Fault::new(
                                    Code::Schema,
                                    header.offset,
                                    "first frame must define schema",
                                ));
                            }
                            let stamp = GroupStamp::decode(prefix, header.payload_offset)?;
                            Ok(query.window(stamp.span).is_some())
                        },
                    );
                    self.core.physical(before - input.len());
                    if let Some((frame, kept)) = result? {
                        self.accept(frame, kept, deliver)?;
                    }
                    self.core
                        .evidence
                        .metrics
                        .observe_frame(self.decoder.peak_bytes());
                }
                Phase::Trailer {
                    index_offset,
                    index_end,
                    bytes,
                    used,
                } => {
                    let len = input.len().min(TRAILER_LEN - *used);
                    bytes[*used..*used + len].copy_from_slice(&input[..len]);
                    *used += len;
                    input = &input[len..];
                    self.position = checked_end(self.position, len)?;
                    self.core.physical(len);
                    if *used == TRAILER_LEN {
                        let trailer = Trailer::decode(bytes, *index_end)?;
                        if trailer.index_offset != *index_offset {
                            return Err(Fault::new(
                                Code::Index,
                                *index_end + 4,
                                "footer names a different index",
                            ));
                        }
                        self.phase = Phase::Complete;
                    }
                }
                Phase::Complete => {
                    return Err(Fault::new(
                        Code::Trailing,
                        self.position,
                        "data after archive footer",
                    ));
                }
                Phase::Failed => unreachable!("failed phase is checked before consuming"),
            }
        }
        Ok(())
    }

    fn accept(
        &mut self,
        frame: Frame,
        kept: bool,
        deliver: &mut impl FnMut(&Schema, Event) -> Result<()>,
    ) -> Result<()> {
        if kept {
            self.core.payload(frame.payload.len());
        }
        if matches!(self.phase, Phase::Schema) {
            self.core.schema(&frame)?;
            self.observed = Some(Index::new(frame.header.end));
            self.phase = Phase::Groups;
            return Ok(());
        }
        let observed = self
            .observed
            .as_mut()
            .ok_or_else(|| Fault::new(Code::State, frame.header.offset, "group before schema"))?;
        match frame.header.kind {
            FrameKind::Schema => Err(Fault::new(
                Code::Schema,
                frame.header.offset,
                "unexpected additional schema",
            )),
            FrameKind::Group => {
                let stamp = GroupStamp::decode(&frame.payload, frame.header.payload_offset)?;
                observed.push(
                    Entry::new(frame.header, stamp),
                    &self.core.options.limits,
                    frame.header.payload_offset,
                )?;
                if !kept {
                    self.core.evidence.metrics.add(Counter::GroupsSkipped, 1);
                    return Ok(());
                }
                if let Some(event) = self.core.group(&frame, stamp)? {
                    deliver(
                        self.core
                            .schema
                            .as_ref()
                            .expect("groups follow a valid schema"),
                        event,
                    )?;
                }
                Ok(())
            }
            FrameKind::Index => {
                self.core.charge_checksum(&frame)?;
                let actual =
                    Index::decode(&frame, observed.first_group(), &self.core.options.limits)?;
                if *observed != actual {
                    return Err(Fault::new(
                        Code::Index,
                        frame.header.offset,
                        "index disagrees with observed groups",
                    ));
                }
                self.phase = Phase::Trailer {
                    index_offset: frame.header.offset,
                    index_end: frame.header.end,
                    bytes: [0; TRAILER_LEN],
                    used: 0,
                };
                Ok(())
            }
            FrameKind::Provenance => {
                // Merge lineage catalog: validate its integrity but ordinary
                // row streaming has no use for its contents.
                self.core.charge_checksum(&frame)?;
                frame.verify()?;
                Ok(())
            }
        }
    }

    pub fn finish(&mut self) -> Result<()> {
        match self.phase {
            Phase::Complete => return Ok(()),
            Phase::Groups if self.decoder.is_between_frames() => {
                self.phase = Phase::Complete;
                return Ok(());
            }
            Phase::Failed => {
                return Err(Fault::new(
                    Code::State,
                    self.position,
                    "cannot finish a failed stream",
                ));
            }
            _ => {}
        }
        let missed = match self.phase {
            Phase::Magic(_) => "archive magic",
            Phase::Schema => "schema frame",
            Phase::Groups => "frame",
            Phase::Trailer { .. } => "footer",
            _ => unreachable!(),
        };
        self.phase = Phase::Failed;
        Err(Fault::new(
            Code::Truncated,
            self.position,
            format!("incomplete {missed}"),
        ))
    }
}
