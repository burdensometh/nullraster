#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkKind {
    Checksum,
    Column,
    Run,
    Value,
    Projection,
    Text,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Work {
    pub checksum: u64,
    pub column: u64,
    pub run: u64,
    pub value: u64,
    pub projection: u64,
    pub text: u64,
}

impl Work {
    pub(crate) fn combine(&mut self, other: &Self) {
        for (kind, cost) in [
            (WorkKind::Checksum, other.checksum),
            (WorkKind::Column, other.column),
            (WorkKind::Run, other.run),
            (WorkKind::Value, other.value),
            (WorkKind::Projection, other.projection),
            (WorkKind::Text, other.text),
        ] {
            self.add(kind, cost);
        }
    }

    pub(super) fn add(&mut self, kind: WorkKind, cost: u64) {
        let target = match kind {
            WorkKind::Checksum => &mut self.checksum,
            WorkKind::Column => &mut self.column,
            WorkKind::Run => &mut self.run,
            WorkKind::Value => &mut self.value,
            WorkKind::Projection => &mut self.projection,
            WorkKind::Text => &mut self.text,
        };
        *target += cost;
    }

    pub fn counters(&self) -> [(&'static str, u64); 6] {
        [
            ("work_checksum", self.checksum),
            ("work_column", self.column),
            ("work_run", self.run),
            ("work_value", self.value),
            ("work_projection", self.projection),
            ("work_text", self.text),
        ]
    }
}
