use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use nullraster::archive::{Damage, IndexMode, Options};
use nullraster::meter::Limits;
use nullraster::rows::RowSpan;

use super::{CommandError, Result};

pub enum Command {
    Help,
    Pack {
        input: PathBuf,
        output: PathBuf,
        indexed: bool,
        exchange: bool,
        sparse: bool,
        limits: Limits,
    },
    Export {
        input: PathBuf,
        output: PathBuf,
        options: Options,
        mode: IndexMode,
        stream: bool,
        chunk: usize,
        evidence: bool,
    },
    Inspect {
        input: PathBuf,
        options: Options,
        mode: IndexMode,
    },
    Audit {
        input: PathBuf,
        scope: nullraster::archive::AuditScope,
        mode: Option<IndexMode>,
    },
    Verify {
        input: PathBuf,
        limits: Limits,
    },
    Repair {
        input: PathBuf,
        output: PathBuf,
        limits: Limits,
        evidence: bool,
    },
    Merge {
        inputs: Vec<PathBuf>,
        output: PathBuf,
        limits: Limits,
        mode: IndexMode,
        evidence: bool,
        provenance: Option<PathBuf>,
    },
    Provenance {
        input: PathBuf,
        limits: Limits,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Pack,
    Export,
    Inspect,
    Audit,
    Verify,
    Repair,
    Merge,
    Provenance,
}

impl Kind {
    fn parse(value: &str) -> Result<Kind> {
        match value {
            "pack" => Ok(Self::Pack),
            "export" => Ok(Self::Export),
            "inspect" => Ok(Self::Inspect),
            "audit-archive" => Ok(Self::Audit),
            "verify" => Ok(Self::Verify),
            "repair-index" => Ok(Self::Repair),
            "merge" | "merge-shards" => Ok(Self::Merge),
            "provenance" | "lineage" | "sources" => Ok(Self::Provenance),
            _ => Err(problem(format!("unknown command {value}"))),
        }
    }

    fn positionals(self) -> usize {
        match self {
            Self::Pack | Self::Export | Self::Repair => 2,
            Self::Inspect | Self::Audit | Self::Verify | Self::Provenance => 1,
            // Merge takes one or more shards followed by the output path;
            // its count is validated separately.
            Self::Merge => 0,
        }
    }

    fn allows(self, flag: &str) -> bool {
        match flag {
            "--max-frame" | "--max-rows" | "--max-cells" | "--max-columns" | "--max-groups"
            | "--max-line" | "--max-work" | "--max-working" => true,
            "--no-index" | "--exchange" | "--sparse" => self == Self::Pack,
            "--stream" | "--seek" | "--chunk" | "--columns" | "--damage" => self == Self::Export,
            "--range" | "--index" => matches!(
                self,
                Self::Inspect | Self::Export | Self::Audit | Self::Merge
            ),
            "--evidence" => matches!(self, Self::Export | Self::Repair | Self::Merge),
            "--provenance" => self == Self::Merge,
            _ => false,
        }
    }
}

struct Flags {
    options: Options,
    mode: IndexMode,
    stream: Option<bool>,
    seen: BTreeSet<String>,
    indexed: bool,
    exchange: bool,
    sparse: bool,
    evidence: bool,
    chunk: usize,
    provenance: Option<PathBuf>,
}

impl Default for Flags {
    fn default() -> Self {
        Self {
            options: Options::default(),
            mode: IndexMode::Recover,
            stream: None,
            seen: BTreeSet::new(),
            indexed: true,
            exchange: false,
            sparse: false,
            evidence: false,
            chunk: 32 * 1024,
            provenance: None,
        }
    }
}

impl Flags {
    fn apply(&mut self, flag: &str, arguments: &mut impl Iterator<Item = OsString>) -> Result<()> {
        if !self.seen.insert(flag.to_owned()) {
            return Err(problem(format!("duplicate argument {flag}")));
        }
        match flag {
            "--no-index" => self.indexed = false,
            "--exchange" => self.exchange = true,
            "--sparse" => self.sparse = true,
            "--stream" | "--seek" => {
                if self.stream.replace(flag == "--stream").is_some() {
                    return Err(problem("choose a single archive access mode"));
                }
            }
            "--evidence" => self.evidence = true,
            "--provenance" => {
                self.provenance = Some(PathBuf::from(read_flag(arguments, flag)?));
            }
            "--range" => {
                let span = read_flag(arguments, flag)?;
                let (start, end) = span
                    .split_once(':')
                    .ok_or_else(|| problem("range must be START:END"))?;
                let from = number(start, flag)?;
                let to = number(end, flag)?;
                self.options.query.range = Some(
                    RowSpan::new(from, to).map_err(|_| problem("range end precedes its start"))?,
                );
            }
            "--columns" => {
                let value = read_flag(arguments, flag)?;
                self.options.query.columns =
                    Some(read_columns(&value, self.options.limits.columns)?);
            }
            "--index" => {
                self.mode = match read_flag(arguments, flag)?.as_str() {
                    "required" => IndexMode::Required,
                    "recover" => IndexMode::Recover,
                    "rebuild" => IndexMode::Rebuild,
                    _ => return Err(problem("index mode must be required, recover, or rebuild")),
                };
            }
            "--damage" => {
                self.options.damage = match read_flag(arguments, flag)?.as_str() {
                    "stop" => Damage::Stop,
                    "report" => Damage::Report,
                    _ => return Err(problem("damage mode must be stop or report")),
                };
            }
            "--chunk" => {
                self.chunk = number(&read_flag(arguments, flag)?, flag)?;
                if !(1..=1024 * 1024).contains(&self.chunk) {
                    return Err(problem("chunk size must be 1–1048576 bytes"));
                }
            }
            "--max-work" => self.options.limits.work = number(&read_flag(arguments, flag)?, flag)?,
            _ => {
                let limits = &mut self.options.limits;
                let value = number(&read_flag(arguments, flag)?, flag)?;
                match flag {
                    "--max-frame" => limits.frame_bytes = value,
                    "--max-rows" => limits.group_rows = value,
                    "--max-cells" => limits.cells = value,
                    "--max-columns" => limits.columns = value,
                    "--max-groups" => limits.groups = value,
                    "--max-line" => limits.text_line_bytes = value,
                    "--max-working" => limits.working_bytes = value,
                    _ => return Err(problem(format!("unknown flag {flag}"))),
                }
            }
        }
        Ok(())
    }

    fn into_command(self, kind: Kind, mut paths: Vec<PathBuf>) -> Result<Command> {
        if kind == Kind::Merge {
            if paths.len() < 2 {
                return Err(problem(
                    "merge requires one or more SHARD inputs followed by the OUTPUT path",
                ));
            }
            let output = paths.pop().expect("merge output");
            let dash = Path::new("-");
            if paths
                .iter()
                .chain(std::iter::once(&output))
                .any(|path| path.as_path() == dash)
            {
                return Err(problem(
                    "merge requires file paths; standard streams are not supported",
                ));
            }
            if self
                .provenance
                .as_ref()
                .is_some_and(|path| path.as_path() == dash)
            {
                return Err(problem(
                    "--provenance names a report file, not standard output",
                ));
            }
            return Ok(Command::Merge {
                inputs: paths,
                output,
                limits: self.options.limits.clone(),
                mode: self.mode,
                evidence: self.evidence,
                provenance: self.provenance,
            });
        }
        if kind == Kind::Provenance {
            if paths.len() != 1 {
                return Err(problem("provenance expects exactly one archive path"));
            }
            return Ok(Command::Provenance {
                input: paths.pop().expect("provenance input"),
                limits: self.options.limits.clone(),
            });
        }
        if paths.len() != kind.positionals() {
            return Err(problem(format!(
                "expected {} path arguments",
                kind.positionals()
            )));
        }
        let output = if paths.len() == 2 { paths.pop() } else { None };
        let input = paths.pop().expect("argument count checked");
        let limits = self.options.limits.clone();
        match kind {
            Kind::Pack if self.exchange && self.sparse => {
                Err(problem("choose one input table layout"))
            }
            Kind::Pack => Ok(Command::Pack {
                input,
                output: output.expect("pack output"),
                indexed: self.indexed,
                exchange: self.exchange,
                sparse: self.sparse,
                limits,
            }),
            Kind::Export => {
                let stream = self.stream.unwrap_or(input == PathBuf::from("-"));
                if stream && self.seen.contains("--index") {
                    return Err(problem("index selection requires seek access"));
                }
                if !stream && self.seen.contains("--chunk") {
                    return Err(problem("chunk selection requires stream access"));
                }
                if self
                    .options
                    .query
                    .columns
                    .as_ref()
                    .is_some_and(|ids| ids.len() > limits.columns)
                {
                    return Err(problem("column list exceeds configured projection width"));
                }
                Ok(Command::Export {
                    input,
                    output: output.expect("export output"),
                    options: self.options,
                    mode: self.mode,
                    stream,
                    chunk: self.chunk,
                    evidence: self.evidence,
                })
            }
            Kind::Inspect => Ok(Command::Inspect {
                input,
                options: self.options,
                mode: self.mode,
            }),
            Kind::Audit => {
                let is_pipe = input == PathBuf::from("-");
                if is_pipe && self.seen.contains("--index") {
                    return Err(problem("archive audit from stdin cannot seek"));
                }
                Ok(Command::Audit {
                    input,
                    scope: nullraster::archive::AuditScope {
                        limits,
                        range: self.options.query.range,
                    },
                    mode: (!is_pipe).then_some(self.mode),
                })
            }
            Kind::Verify => Ok(Command::Verify { input, limits }),
            Kind::Repair => Ok(Command::Repair {
                input,
                output: output.expect("repair output"),
                limits,
                evidence: self.evidence,
            }),
            // Merge and Provenance return from the arity-specific block above.
            Kind::Merge | Kind::Provenance => {
                Err(problem("internal error: command arity was not handled"))
            }
        }
    }
}

pub fn parse(mut arguments: impl Iterator<Item = OsString>) -> Result<Command> {
    let Some(first) = arguments.next() else {
        return Ok(Command::Help);
    };
    if first == "--help" || first == "help" {
        return Ok(Command::Help);
    }
    let name = first
        .to_str()
        .ok_or_else(|| problem("command must be Unicode"))?;
    let kind = Kind::parse(name)?;
    let mut paths = Vec::new();
    let mut flags = Flags::default();
    let mut positional = false;
    while let Some(argument) = arguments.next() {
        if !positional {
            if let Some(flag) = argument.to_str() {
                if flag == "--" {
                    positional = true;
                    continue;
                }
                if flag.starts_with("--") {
                    if !kind.allows(flag) {
                        return Err(problem(format!("{flag} does not apply to {name}")));
                    }
                    flags.apply(flag, &mut arguments)?;
                    continue;
                }
            }
        }
        paths.push(PathBuf::from(argument));
    }
    flags.into_command(kind, paths)
}

fn read_flag(arguments: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<String> {
    let argument = arguments
        .next()
        .ok_or_else(|| problem(format!("{flag} needs a value")))?;
    argument
        .into_string()
        .map_err(|_| problem(format!("{flag} requires a Unicode value")))
}

fn read_columns(value: &str, limit: usize) -> Result<Vec<u16>> {
    if value.is_empty() {
        return Ok(Vec::new());
    }
    let mut columns = Vec::new();
    let count = value.split(',').count();
    if count > limit.max(u16::MAX as usize) {
        return Err(problem("too many projected columns"));
    }
    columns
        .try_reserve_exact(count)
        .map_err(|_| problem("cannot reserve column selection"))?;
    for field in value.split(',') {
        let id = number(field, "--columns")?;
        if id == 0 {
            return Err(problem("column IDs start at 1"));
        }
        columns.push(id);
    }
    Ok(columns)
}

fn number<T: std::str::FromStr>(value: &str, flag: &str) -> Result<T> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(problem(format!(
            "{flag} expects a nonnegative decimal integer"
        )));
    }
    value
        .parse()
        .map_err(|_| problem(format!("{flag} value is out of range")))
}

fn problem(description: impl Into<String>) -> CommandError {
    CommandError::Usage(description.into())
}
