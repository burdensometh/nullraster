use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nullraster::wire::{Code, Fault, Result};

static SERIAL: AtomicU64 = AtomicU64::new(0);

pub fn open_read(path: &Path) -> Result<Box<dyn Read>> {
    if path == Path::new("-") {
        Ok(Box::new(io::stdin()))
    } else {
        let file = File::open(path).map_err(|error| Fault::io(error, 0))?;
        Ok(Box::new(file))
    }
}

struct Temporary {
    path: PathBuf,
}

impl Temporary {
    fn open(parent: &Path) -> Result<(Self, File)> {
        for _ in 0..32 {
            let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
            let suffix = format!(".nullraster-{}-{serial}.part", std::process::id());
            let path = parent.join(suffix);
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => return Ok((Self { path }, file)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(Fault::io(error, 0)),
            }
        }
        Err(Fault::new(Code::Io, 0, "could not create adjacent staging file"))
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub fn atomic_file<T>(
    destination: &Path,
    operation: impl FnOnce(&mut dyn Write) -> Result<T>,
) -> Result<T> {
    let parent = destination.parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if destination.file_name().is_none() {
        return Err(Fault::new(Code::Io, 0, "destination does not name a file"));
    }
    let (temporary, file) = Temporary::open(parent)?;
    let mut output = BufWriter::new(file);
    let value = operation(&mut output)?;
    output.flush().map_err(|error| Fault::io(error, 0))?;
    output.get_ref().sync_all().map_err(|error| Fault::io(error, 0))?;
    drop(output);
    std::fs::hard_link(&temporary.path, destination).map_err(|error| Fault::io(error, 0))?;
    Ok(value)
}

/// A batch output staged as a uniquely named adjacent file. The caller owns the
/// open [`File`] (usually wrapped in a [`BufWriter`]); after the batch transfer
/// finishes and the writer is synced, [`StagedOutput::publish`] links the stage
/// to the final destination. Dropping an unpublished stage removes the temp
/// file, so a failed batch never leaves published partial deliveries.
pub struct StagedOutput {
    temp: PathBuf,
    destination: PathBuf,
    published: bool,
}

impl StagedOutput {
    pub fn create(parent: &Path, destination: PathBuf) -> Result<(Self, File)> {
        for _ in 0..32 {
            let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
            let suffix = format!(".nullraster-batch-{}-{serial}.part", std::process::id());
            let path = parent.join(suffix);
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(file) => {
                    return Ok((
                        Self { temp: path, destination, published: false },
                        file,
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(Fault::io(error, 0)),
            }
        }
        Err(Fault::new(Code::Io, 0, "could not create adjacent batch staging file"))
    }

    pub fn publish(mut self) -> Result<()> {
        std::fs::hard_link(&self.temp, &self.destination)
            .map_err(|error| Fault::io(error, 0))?;
        let _ = std::fs::remove_file(&self.temp);
        self.published = true;
        Ok(())
    }
}

impl Drop for StagedOutput {
    fn drop(&mut self) {
        if !self.published {
            let _ = std::fs::remove_file(&self.temp);
        }
    }
}
