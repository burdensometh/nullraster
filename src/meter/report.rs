use super::Work;
use crate::rows::RowSpan;
use crate::wire::{Code, Fault, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counter {
    PhysicalBytes,
    PayloadBytes,
    GroupsDecoded,
    GroupsSkipped,
    RawCells,
    DeliveredCells,
    DeliveredRows,
    GapRows,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Metrics {
    pub physical_bytes: u64,
    pub payload_bytes: u64,
    pub groups_decoded: u64,
    pub groups_skipped: u64,
    pub raw_cells: u64,
    pub delivered_cells: u64,
    pub delivered_rows: u64,
    pub gap_rows: u64,
    pub peak_frame_bytes: usize,
    pub peak_cells: usize,
    pub work: u64,
    pub operations: Work,
    pub peak_working_bytes: usize,
}

impl Metrics {
    pub fn add(&mut self, counter: Counter, amount: u64) {
        let value = match counter {
            Counter::PhysicalBytes => &mut self.physical_bytes,
            Counter::PayloadBytes => &mut self.payload_bytes,
            Counter::GroupsDecoded => &mut self.groups_decoded,
            Counter::GroupsSkipped => &mut self.groups_skipped,
            Counter::RawCells => &mut self.raw_cells,
            Counter::DeliveredCells => &mut self.delivered_cells,
            Counter::DeliveredRows => &mut self.delivered_rows,
            Counter::GapRows => &mut self.gap_rows,
        };
        *value = value.saturating_add(amount);
    }

    pub fn observe_frame(&mut self, bytes: usize) {
        self.peak_frame_bytes = self.peak_frame_bytes.max(bytes);
    }

    pub fn observe_working_set(&mut self, bytes: usize) {
        self.peak_working_bytes = self.peak_working_bytes.max(bytes);
    }

    pub fn observe_cells(&mut self, cells: usize) {
        self.peak_cells = self.peak_cells.max(cells);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    Stream,
    Index,
    Rebuilt,
}

impl Coverage {
    pub fn name(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::Index => "index",
            Self::Rebuilt => "rebuilt",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evidence {
    pub coverage: Coverage,
    pub metrics: Metrics,
    pub index_fault: Option<Fault>,
    pub requested: Option<RowSpan>,
}

impl Evidence {
    pub fn ensure_complete(&self) -> Result<()> {
        if self.metrics.gap_rows != 0 {
            return Err(Fault::new(Code::Interval, 0, "delivery includes uncertain rows"));
        }
        Ok(())
    }
}
