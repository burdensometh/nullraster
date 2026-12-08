use super::{Codec, Scale};
use crate::meter::{Budget, WorkKind};
use crate::rows::Cell;
use crate::wire::{Code, Cursor, Fault, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Absent = 0,
    Null = 1,
    Value = 2,
}

impl State {
    pub fn of(cell: Cell) -> Self {
        match cell {
            Cell::Absent => Self::Absent,
            Cell::Null => Self::Null,
            Cell::Value(_) | Cell::Fixed(_) => Self::Value,
        }
    }

    fn read(input: &mut Cursor<'_>) -> Result<Self> {
        let offset = input.offset();
        match input.u8()? {
            0 => Ok(Self::Absent),
            1 => Ok(Self::Null),
            2 => Ok(Self::Value),
            _ => Err(Fault::new(Code::Run, offset, "unknown row state")),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Run {
    pub state: State,
    pub first: usize,
    pub len: usize,
    pub offset: u64,
}

pub struct RunReader<'a> {
    input: Cursor<'a>,
    total: usize,
    read: usize,
    prior: Option<State>,
}

impl<'a> RunReader<'a> {
    pub fn new(input: Cursor<'a>, total: usize) -> Self {
        Self {
            input,
            total,
            read: 0,
            prior: None,
        }
    }

    pub fn next_run(&mut self) -> Result<Option<Run>> {
        if self.read == self.total {
            self.input.end()?;
            return Ok(None);
        }
        let offset = self.input.offset();
        let state = State::read(&mut self.input)?;
        let len_offset = self.input.offset();
        let len = usize::try_from(self.input.uvar()?)
            .map_err(|_| Fault::new(Code::Run, len_offset, "run length is too wide"))?;
        if len == 0 || len > self.total - self.read {
            return Err(Fault::new(Code::Run, len_offset, "run length does not fit remaining rows"));
        }
        if self.prior == Some(state) {
            return Err(Fault::new(Code::Run, offset, "adjacent state runs must be merged"));
        }
        let first = self.read;
        self.read += len;
        self.prior = Some(state);
        Ok(Some(Run {
            state,
            first,
            len,
            offset,
        }))
    }
}

pub struct ValueReader<'a> {
    input: Cursor<'a>,
    codec: Codec,
    scale: Scale,
    fixed_point: bool,
    previous: Option<i64>,
}

impl<'a> ValueReader<'a> {
    pub fn new(input: Cursor<'a>, codec: Codec, scale: Scale, fixed_point: bool) -> Self {
        Self {
            input,
            codec,
            scale,
            fixed_point,
            previous: None,
        }
    }

    pub fn next_value(&mut self, budget: &mut Budget) -> Result<(i64, bool)> {
        let offset = self.input.offset();
        budget.charge(WorkKind::Value, 1, offset)?;
        let token = match self.codec {
            Codec::Fixed => self.input.i64()?,
            Codec::Absolute | Codec::Delta => self.input.ivar()?,
        };
        let raw = match (self.codec, self.previous) {
            (Codec::Delta, Some(previous)) => previous.checked_add(token)
                .ok_or_else(|| Fault::new(
                    Code::Integer,
                    offset,
                    "delta addition exceeds signed range",
                ))?,
            _ => token,
        };
        let logical = self.scale.apply(raw, offset)?;
        self.previous = Some(raw);
        Ok((logical, self.fixed_point))
    }

    pub fn finish(self) -> Result<()> {
        self.input.end()
    }
}

pub struct ColumnReader<'a> {
    pub runs: RunReader<'a>,
    pub values: ValueReader<'a>,
}

impl ColumnReader<'_> {
    pub fn visit(
        mut self,
        budget: &mut Budget,
        wanted: std::ops::Range<usize>,
        mut receive: impl FnMut(usize, Cell),
    ) -> Result<()> {
        while let Some(run) = self.runs.next_run()? {
            budget.charge(WorkKind::Run, 1, run.offset)?;
            let finish = run.first + run.len;
            let begin_output = run.first.max(wanted.start);
            let end_output = finish.min(wanted.end);
            match run.state {
                State::Absent | State::Null => {
                    let cell = if run.state == State::Absent {
                        Cell::Absent
                    } else {
                        Cell::Null
                    };
                    for row in begin_output..end_output {
                        receive(row, cell);
                    }
                }
                State::Value => {
                    for row in run.first..finish {
                        let (value, fixed_point) = self.values.next_value(budget)?;
                        if (begin_output..end_output).contains(&row) {
                            receive(row, Cell::value(value, fixed_point));
                        }
                    }
                }
            }
        }
        self.values.finish()
    }
}
