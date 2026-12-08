mod args;
mod local;

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::path::Path;

use nullraster::archive::{audit_seek, audit_stream, reindex, SeekReader};
use nullraster::delivery::{
    export_seek, export_stream, pack_exchange, pack_sparse, pack_table, write_evidence, write_inventory,
    write_summary, AuditOutput, ExchangeReader,
};
use nullraster::wire::Fault;

use self::args::Command;
use self::local::{atomic_file, open_read};

const HELP: &str = r#"NullRaster archive and exchange interface

pack [--no-index] [--exchange | --sparse] INPUT OUTPUT
export [--stream | --seek] [--index required|recover|rebuild] [--chunk N]
       [--range START:END] [--columns ID,ID,...] [--damage report|stop]
       [--filter COND[,COND...]] [--filter-mode and|or]
       [--gt ID>VALUE] [--null ID] [--absent ID]
       [--evidence] INPUT OUTPUT
inspect [--index required|recover|rebuild] [--range START:END] INPUT
audit-archive [--index required|recover|rebuild] [--range START:END] INPUT
verify INPUT
repair-index [--evidence] INPUT OUTPUT

Filter conditions use column IDs and may name columns absent from --columns;
those columns are evaluated but only appear in output when requested.
Condition forms: ID>INTEGER (strict numeric), ID~ (explicit null),
ID- (absent/not supplied). Multiple conditions combine with and
(intersection, default) or or (union). Export records are D (delivered),
X (excluded by the filter) and G (damaged/unjudgeable group); the E footer
counts rows, lost gap rows and excluded rows.

INPUT and OUTPUT may be - for supported streaming paths.
Output paths are created as new files.
--evidence writes archive counters to stderr.
Limits are available as --max-frame, --max-rows, --max-columns,
--max-cells, --max-groups, --max-line, --max-work, and --max-working."#;

pub enum CommandError {
    Usage(String),
    Operation(Fault),
}

impl CommandError {
    pub fn status(&self) -> u8 {
        match self {
            Self::Usage(_) => 2,
            Self::Operation(_) => 1,
        }
    }
}

impl From<Fault> for CommandError {
    fn from(error: Fault) -> Self {
        Self::Operation(error)
    }
}

impl std::fmt::Display for CommandError {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Usage(detail) => write!(output, "{detail}\n\n{HELP}"),
            Self::Operation(fault) => write!(output, "{fault}"),
        }
    }
}

type Result<T> = std::result::Result<T, CommandError>;

pub fn run(arguments: impl Iterator<Item = OsString>) -> Result<()> {
    let command = args::parse(arguments)?;
    match command {
        Command::Help => {
            let mut stdout = io::stdout().lock();
            writeln!(stdout, "{HELP}").map_err(|error| Fault::io(error, 0))?;
            Ok(())
        }
        Command::Pack { input, output, exchange, sparse, indexed, limits } => {
            let source = open_read(&input)?;
            let ingest = |target: &mut dyn Write| {
                if exchange {
                    pack_exchange(BufReader::new(source), target, limits, indexed)?;
                } else if sparse {
                    pack_sparse(BufReader::new(source), target, limits, indexed)?;
                } else {
                    pack_table(BufReader::new(source), target, limits, indexed)?;
                }
                Ok(())
            };
            destination(&output, ingest)
        }
        Command::Export { input, output, options, mode, stream, chunk, evidence } => {
            if !stream && input == Path::new("-") {
                return Err(CommandError::Usage("seek requires a file input".into()));
            }
            let transfer = if stream {
                destination(&output, |target| export_stream(open_read(&input)?, target, options, chunk))?
            } else {
                let source = open_file(&input)?;
                destination(&output, |target| export_seek(source, target, options, mode))?
            };
            if evidence {
                write_evidence(&mut io::stderr().lock(), &transfer.source)?;
            }
            Ok(())
        }
        Command::Inspect { input, options, mode } => {
            let range = options.query.range;
            let reader = SeekReader::open(open_file(&input)?, options, mode)?;
            write_inventory(&mut io::stdout().lock(), reader.schema(), reader.index(), range)?;
            write_evidence(&mut io::stderr().lock(), reader.evidence())?;
            Ok(())
        }
        Command::Audit { input, scope, mode } => {
            let mut receiver = AuditOutput::new(io::stdout().lock());
            let summary = match mode {
                Some(mode) => audit_seek(open_file(&input)?, scope, mode, |_, receipt| {
                    receiver.receive(receipt)
                })?,
                None => audit_stream(open_read(&input)?, scope, |_, receipt| {
                    receiver.receive(receipt)
                })?,
            };
            receiver.finish(&summary)?;
            write_evidence(&mut io::stderr().lock(), &summary.source)?;
            summary.ensure_clean()?;
            Ok(())
        }
        Command::Verify { input, limits } => {
            let reader = ExchangeReader::new(BufReader::new(open_read(&input)?), limits)?;
            let report = reader.finish()?;
            write_summary(&mut io::stdout().lock(), &report)?;
            Ok(())
        }
        Command::Repair { input, output, limits, evidence } => {
            let source = open_file(&input)?;
            let report = destination(&output, |target| reindex(source, target, limits))?;
            if evidence {
                write_evidence(&mut io::stderr().lock(), &report)?;
            }
            Ok(())
        }
    }
}

fn open_file(file: &Path) -> Result<File> {
    if file == Path::new("-") {
        return Err(CommandError::Usage("this operation requires a file input".to_owned()));
    }
    File::open(file).map_err(|error| Fault::io(error, 0).into())
}

fn destination<T>(
    path: &Path,
    operation: impl FnOnce(&mut dyn Write) -> nullraster::wire::Result<T>,
) -> Result<T> {
    if path == Path::new("-") {
        let mut standard_output = io::stdout().lock();
        Ok(operation(&mut standard_output)?)
    } else {
        Ok(atomic_file(path, operation)?)
    }
}
