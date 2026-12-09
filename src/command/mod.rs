mod args;
mod local;

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::path::Path;

use nullraster::archive::{
    audit_seek, audit_stream, merge_shards, read_provenance, reindex, write_provenance_table,
    MergeOptions, MergeSource, SeekReader,
};
use nullraster::delivery::{
    export_seek, export_stream, pack_exchange, pack_sparse, pack_table, write_evidence,
    write_inventory, write_summary, AuditOutput, ExchangeReader,
};
use nullraster::wire::{Code, Fault};

use self::args::Command;
use self::local::{atomic_file, open_read};

const HELP: &str = r#"NullRaster archive and exchange interface

pack [--no-index] [--exchange | --sparse] INPUT OUTPUT
export [--stream | --seek] [--index required|recover|rebuild] [--chunk N]
       [--range START:END] [--columns ID,ID,...] [--damage report|stop]
       [--evidence] INPUT OUTPUT
inspect [--index required|recover|rebuild] [--range START:END] INPUT
audit-archive [--index required|recover|rebuild] [--range START:END] INPUT
verify INPUT
repair-index [--evidence] INPUT OUTPUT
merge [--index required|recover|rebuild] [--evidence] [--provenance REPORT]
      SHARD [SHARD...] OUTPUT
provenance INPUT

merge combines shards with identical column IDs and ID->name mappings
(columns may be in a different order), sorts groups by absolute row number,
and embeds a lineage catalog mapping every range to its source and original
byte interval. Overlapping ranges or damaged groups abort the merge and are
reported with their sources; OUTPUT is published only after a clean plan
and complete write. The lineage table is printed to stdout; `provenance
INPUT` reopens a merged archive and prints the same catalog.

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
        Command::Pack {
            input,
            output,
            exchange,
            sparse,
            indexed,
            limits,
        } => {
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
        Command::Export {
            input,
            output,
            options,
            mode,
            stream,
            chunk,
            evidence,
        } => {
            if !stream && input == Path::new("-") {
                return Err(CommandError::Usage("seek requires a file input".into()));
            }
            let transfer = if stream {
                destination(&output, |target| {
                    export_stream(open_read(&input)?, target, options, chunk)
                })?
            } else {
                let source = open_file(&input)?;
                destination(&output, |target| export_seek(source, target, options, mode))?
            };
            if evidence {
                write_evidence(&mut io::stderr().lock(), &transfer.source)?;
            }
            Ok(())
        }
        Command::Inspect {
            input,
            options,
            mode,
        } => {
            let range = options.query.range;
            let limits = options.limits.clone();
            let reader = SeekReader::open(open_file(&input)?, options, mode)?;
            let evidence = reader.evidence().clone();
            let mut stdout = io::stdout().lock();
            write_inventory(&mut stdout, reader.schema(), reader.index(), range)?;
            // Merged archives carry a lineage catalog; append it so a plain
            // `inspect` reopening also reveals each range's source/offset.
            let mut source_file = reader.into_inner();
            if let Some(catalog) = read_provenance(&mut source_file, &limits)? {
                write_provenance_table(&mut stdout, &catalog)?;
            }
            write_evidence(&mut io::stderr().lock(), &evidence)?;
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
            let _stdout_lock = receiver.finish(&summary)?;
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
        Command::Repair {
            input,
            output,
            limits,
            evidence,
        } => {
            let source = open_file(&input)?;
            let report = destination(&output, |target| reindex(source, target, limits))?;
            if evidence {
                write_evidence(&mut io::stderr().lock(), &report)?;
            }
            Ok(())
        }
        Command::Merge {
            inputs,
            output,
            limits,
            mode,
            evidence,
            provenance: report_path,
        } => {
            let mut sources = Vec::with_capacity(inputs.len());
            for path in &inputs {
                let file = File::open(path)
                    .map_err(|error| CommandError::Operation(Fault::io(error, 0)))?;
                sources.push(MergeSource {
                    name: path.display().to_string(),
                    reader: file,
                });
            }
            let options = MergeOptions {
                limits,
                index_mode: mode,
                indexed: true,
            };
            // Atomic staging: the final OUTPUT path is hard-linked only after
            // the whole merge (plan + encode + flush) succeeds, so a rejected
            // overlap/schema/bad-group merge leaves no target archive.
            let report = atomic_file(&output, move |target| {
                merge_shards(sources, target, options).map_err(|error| error.into_fault())
            })?;
            write_provenance_table(&mut io::stdout().lock(), &report.catalog)?;
            if let Some(path) = report_path {
                let mut report_file = File::create(&path).map_err(|error| Fault::io(error, 0))?;
                write_provenance_table(&mut report_file, &report.catalog)?;
                report_file
                    .sync_all()
                    .map_err(|error| Fault::io(error, 0))?;
            }
            if evidence {
                let mut stderr = io::stderr().lock();
                writeln!(
                    stderr,
                    "merge\tsources\t{}\tgroups\t{}\trows\t{}",
                    report.catalog.sources.len(),
                    report.groups,
                    report.rows,
                )
                .map_err(|error| Fault::io(error, 0))?;
            }
            Ok(())
        }
        Command::Provenance { input, limits } => {
            let mut source = open_file(&input)?;
            let Some(catalog) = read_provenance(&mut source, &limits)? else {
                return Err(CommandError::Operation(Fault::new(
                    Code::State,
                    0,
                    "archive carries no merge provenance frame; merge shards with `nullraster merge`",
                )));
            };
            write_provenance_table(&mut io::stdout().lock(), &catalog)?;
            Ok(())
        }
    }
}

fn open_file(file: &Path) -> Result<File> {
    if file == Path::new("-") {
        return Err(CommandError::Usage(
            "this operation requires a file input".to_owned(),
        ));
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
