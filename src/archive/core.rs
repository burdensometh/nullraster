use crate::meter::{Budget, Counter, Coverage, Evidence, Metrics, WorkKind};
use crate::rows::{decode_group, Batch, Event, Gap, GroupStamp, Projection, RowSpan, Schema};
use crate::wire::{Code, Fault, Frame, FrameKind, Result, FRAME_HEADER};

use super::{frame_origin, Damage, Options};

pub(crate) struct ReaderCore {
    pub options: Options,
    pub evidence: Evidence,
    pub schema: Option<Schema>,
    access: Option<Projection>,
    budget: Budget,
}

impl ReaderCore {
    pub fn new(options: Options, coverage: Coverage) -> Self {
        let requested = options.query.range;
        let budget = Budget::new(options.limits.work);
        Self {
            options,
            evidence: Evidence {
                coverage,
                requested,
                metrics: Metrics::default(),
                index_fault: None,
            },
            schema: None,
            access: None,
            budget,
        }
    }

    pub fn physical(&mut self, bytes: usize) {
        self.evidence.metrics.add(Counter::PhysicalBytes, bytes as u64);
    }

    pub fn payload(&mut self, size: usize) {
        self.evidence.metrics.observe_frame(size.saturating_add(FRAME_HEADER));
        self.evidence.metrics.add(Counter::PayloadBytes, size as u64);
    }

    pub fn schema(&mut self, frame: &Frame) -> Result<()> {
        if frame.header.kind != FrameKind::Schema {
            return Err(Fault::new(Code::Schema, frame.header.offset, "first frame must define schema"));
        }
        self.charge_checksum(frame)?;
        frame.verify()?;
        let schema = Schema::decode(&frame.payload, frame.header.payload_offset, &self.options.limits)?;
        self.access = Some(self.options.query.compile(&schema, &self.options.limits)?);
        self.schema = Some(schema);
        Ok(())
    }

    pub fn charge_checksum(&mut self, frame: &Frame) -> Result<()> {
        self.budget.charge(
            WorkKind::Checksum,
            frame.payload.len() as u64,
            frame.header.payload_offset,
        )?;
        self.finish_work();
        Ok(())
    }

    fn finish_work(&mut self) {
        self.evidence.metrics.work = self.budget.used();
        self.evidence.metrics.operations = self.budget.observations().clone();
    }

    pub fn group(&mut self, frame: &Frame, stamp: GroupStamp) -> Result<Option<Event>> {
        let Some(window) = self.options.query.window(stamp.span) else {
            self.evidence.metrics.add(Counter::GroupsSkipped, 1);
            return Ok(None);
        };
        let schema = self.schema.as_ref()
            .ok_or_else(|| Fault::new(Code::State, frame.header.offset, "missing schema"))?;
        let projection = self.access.as_ref()
            .ok_or_else(|| Fault::new(Code::State, frame.header.offset, "missing projection"))?;
        let result = decode_group(
            frame,
            stamp,
            schema,
            projection,
            window,
            &self.options.limits,
            &mut self.budget,
            &mut self.evidence.metrics,
        );
        self.finish_work();
        let event = match result {
            Ok(batch) => {
                self.evidence.metrics.add(Counter::GroupsDecoded, 1);
                Event::Data(batch)
            }
            Err(fault) if fault.code != Code::Limit && self.options.damage == Damage::Report => {
                self.evidence.metrics.add(Counter::GapRows, window.count());
                Event::Gap(Gap { span: window, origin: frame_origin(frame.header), fault })
            }
            Err(fault) => return Err(fault),
        };
        Ok(Some(event))
    }

    /// Decode one physical group exactly once against a caller-supplied shared
    /// projection and bounding window. The batch fan-out layer reprojects the
    /// returned matrix into every request's own window and column order.
    pub(crate) fn decode_shared(
        &mut self,
        frame: &Frame,
        stamp: GroupStamp,
        plan: &Projection,
        window: RowSpan,
    ) -> Result<Batch> {
        let schema = self.schema.as_ref()
            .ok_or_else(|| Fault::new(Code::State, frame.header.offset, "missing schema"))?;
        let result = decode_group(
            frame,
            stamp,
            schema,
            plan,
            window,
            &self.options.limits,
            &mut self.budget,
            &mut self.evidence.metrics,
        );
        self.finish_work();
        let batch = result?;
        self.evidence.metrics.add(Counter::GroupsDecoded, 1);
        Ok(batch)
    }
}
