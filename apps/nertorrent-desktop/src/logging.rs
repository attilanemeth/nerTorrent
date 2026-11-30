use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};

use tracing_subscriber::{EnvFilter, Registry, filter, fmt, prelude::*};

const TRACKER_TARGET: &str = "nt_session::trackers::failure";
const FILE_BYTES: u64 = 2 * 1024 * 1024;
const RECORD_BYTES: usize = 8 * 1024;
const BUFFERED_RECORDS: usize = 256;

pub(crate) fn init(dir: Option<PathBuf>) -> Option<LogFile> {
    let file = dir.map(LogFile::open).transpose();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn,nt_engine=info".into());
    let sink = file.as_ref().ok().and_then(Option::as_ref).map(|file| {
        let sender = file.sender.clone();
        fmt::layer()
            .with_ansi(false)
            .with_writer(move || Record {
                sender: sender.clone(),
                bytes: Vec::new(),
            })
            .with_filter(filter::filter_fn(|metadata| {
                metadata.target() == TRACKER_TARGET
            }))
    });
    Registry::default()
        .with(filter)
        .with(fmt::layer())
        .with(sink)
        .init();
    match file {
        Ok(file) => file,
        Err(error) => {
            tracing::warn!(%error, "could not open the tracker log file");
            None
        }
    }
}

enum Message {
    Record(Vec<u8>),
    Stop,
}

struct Record {
    sender: mpsc::SyncSender<Message>,
    bytes: Vec<u8>,
}

impl Write for Record {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > RECORD_BYTES.saturating_sub(self.bytes.len()) {
            self.bytes.clear();
            return Err(io::Error::other("tracker log record too long"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Record {
    fn drop(&mut self) {
        if !self.bytes.is_empty() {
            // Tracing can run on a runtime worker. A saturated queue drops the record.
            let _ = self
                .sender
                .try_send(Message::Record(std::mem::take(&mut self.bytes)));
        }
    }
}

pub(crate) struct LogFile {
    sender: mpsc::SyncSender<Message>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl LogFile {
    fn open(dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let path = dir.join("nertorrent.log");
        let file = append(&path)?;
        let size = file.metadata()?.len();
        let (sender, receiver) = mpsc::sync_channel(BUFFERED_RECORDS);
        let worker = thread::Builder::new()
            .name("nt-tracker-log".into())
            .spawn(move || {
                if let Err(error) = write_records(&path, file, size, receiver) {
                    tracing::warn!(%error, "could not write the tracker log file");
                }
            })?;
        Ok(Self {
            sender,
            worker: Mutex::new(Some(worker)),
        })
    }

    /// Drains queued records during synchronous application shutdown.
    pub(crate) fn stop(&self) {
        if let Some(worker) = crate::lock(&self.worker).take() {
            let _ = self.sender.send(Message::Stop);
            let _ = worker.join();
        }
    }
}

impl Drop for LogFile {
    fn drop(&mut self) {
        self.stop();
    }
}

fn append(path: &Path) -> io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

fn write_records(
    path: &Path,
    mut file: File,
    mut size: u64,
    receiver: mpsc::Receiver<Message>,
) -> io::Result<()> {
    while let Ok(Message::Record(record)) = receiver.recv() {
        if size.saturating_add(record.len() as u64) > FILE_BYTES {
            drop(file);
            fs::rename(path, path.with_extension("log.1"))?;
            file = append(path)?;
            size = 0;
        }
        file.write_all(&record)?;
        size += record.len() as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drains_the_file_queue_and_rotates_at_the_size_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nertorrent.log");
        File::create(&path).unwrap().set_len(FILE_BYTES).unwrap();
        let file = LogFile::open(dir.path().to_owned()).unwrap();
        let mut record = Record {
            sender: file.sender.clone(),
            bytes: Vec::new(),
        };
        writeln!(record, "tracker request failed").unwrap();
        drop(record);
        file.stop();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "tracker request failed\n"
        );
        assert_eq!(
            fs::metadata(path.with_extension("log.1")).unwrap().len(),
            FILE_BYTES
        );
    }
}
