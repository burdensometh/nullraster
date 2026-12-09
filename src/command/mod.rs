mod args;
mod local;

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use nullraster::archive::{audit_seek, audit_stream, reindex, SeekReader};
use nullraster::batch::{
    export_batch, parse_inline_request, parse_spec, validate_tag, write_batch_evidence,
    write_batch_result, BatchConfig,
};
use nullraster::delivery::{
    export_seek, export_stream, pack_exchange, pack_sparse, pack_table, write_evidence, write_inventory,
    write_summary, AuditOutput, ExchangeReader,
};
use nullraster::wire::{Code, Fault};

use self::args::Command;
use self::local::{atomic_file, open_read, StagedOutput};

const HELP: &str = r#"NullRaster archive and exchange interface

pack [--no-index] [--exchange | --sparse] INPUT OUTPUT
export [--stream | --seek] [--index required|recover|rebuild] [--chunk N]
       [--range START:END] [--columns ID,ID,...] [--damage report|stop]
       [--evidence] INPUT OUTPUT
batch --spec REQUESTS.tsv | --request TAG|WINDOW|[COLUMNS]...
      --outdir DIR [--index required|recover|rebuild] [--damage report|stop]
      [--evidence] INPUT
inspect [--index required|recover|rebuild] [--range START:END] INPUT
audit-archive [--index required|recover|rebuild] [--range START:END] INPUT
verify INPUT
repair-index [--evidence] INPUT OUTPUT

batch reads the archive once and writes one independently verifiable
NREX exchange per request as DIR/TAG.nrx. Requests keep their list order;
windows intersecting the same physical group share one read and decode.
A request window is '*' or START:END; COLUMNS is a comma list with repeats.
--request may be repeated; without a COLUMNS field all schema columns are used.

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
        Command::Batch { input, spec, requests: inline, outdir, mode, damage, limits, evidence } => {
            let mut batch_requests = Vec::new();
            if let Some(spec_path) = &spec {
                let text = std::fs::read_to_string(spec_path)
                    .map_err(|error| Fault::io(error, 0))?;
                batch_requests.extend(parse_spec(&text)?);
            }
            for value in &inline {
                batch_requests.push(parse_inline_request(value)?);
            }
            if batch_requests.is_empty() {
                return Err(CommandError::Usage("batch request list is empty".into()));
            }
            let mut tags = std::collections::BTreeSet::new();
            for request in &batch_requests {
                let tag = request.tag.as_deref().ok_or_else(|| {
                    CommandError::Usage("every batch request needs a TAG for its output file".into())
                })?;
                validate_tag(tag, 0)?;
                if !tags.insert(tag.to_owned()) {
                    return Err(CommandError::Usage(format!("duplicate batch tag {tag}")));
                }
            }
            std::fs::create_dir_all(&outdir).map_err(|error| Fault::io(error, 0))?;
            let mut destinations: Vec<PathBuf> = Vec::with_capacity(batch_requests.len());
            for request in &batch_requests {
                let tag = request.tag.as_deref().expect("tag checked");
                let destination = outdir.join(format!("{tag}.nrx"));
                if destination.exists() {
                    return Err(Fault::new(
                        Code::Export,
                        0,
                        format!("batch output already exists: {}", destination.display()),
                    )
                    .into());
                }
                destinations.push(destination);
            }

            let source = open_file(&input)?;
            let config = BatchConfig { limits: limits.clone(), damage, index: mode };
            let mut staged = Vec::with_capacity(destinations.len());
            let mut writers = Vec::with_capacity(destinations.len());
            for destination in &destinations {
                let (stage, file) = StagedOutput::create(&outdir, destination.clone())?;
                staged.push(stage);
                writers.push(BufWriter::new(file));
            }

            let run = match export_batch(source, batch_requests.clone(), writers, config) {
                Ok(run) => run,
                Err(fault) => {
                    // Dropping the stages removes every unpublished temp file.
                    drop(staged);
                    return Err(fault.into());
                }
            };

            for (stage, writer) in staged.into_iter().zip(run.writers) {
                let mut writer = writer;
                writer.flush().map_err(|error| Fault::io(error, 0))?;
                writer.get_ref().sync_all().map_err(|error| Fault::io(error, 0))?;
                drop(writer);
                stage.publish()?;
            }

            let destination_refs: Vec<&Path> = destinations.iter().map(PathBuf::as_path).collect();
            write_batch_result(
                &mut io::stdout().lock(),
                &batch_requests,
                &destination_refs,
                &run.tallies,
                &run.summaries,
                &run.evidence,
            )?;
            if evidence {
                write_batch_evidence(
                    &mut io::stderr().lock(),
                    &run.evidence,
                    &batch_requests,
                    &run.tallies,
                    &run.summaries,
                )?;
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
            let _ = receiver.finish(&summary)?;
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
