use std::fmt as std_fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, mpsc};
use std::thread::{self, JoinHandle};

use tracing::field::{Field, Visit};
use tracing_subscriber::field::{RecordFields, VisitOutput};
use tracing_subscriber::fmt::format::{DefaultVisitor, Writer};
use tracing_subscriber::{EnvFilter, Registry, filter, fmt, prelude::*};

const TRACKER_TARGET: &str = "nt_session::trackers::failure";
const STORAGE_LOSS_TARGET: &str = "nt_session::storage_loss";
const FILE_BYTES: u64 = 2 * 1024 * 1024;
const RECORD_BYTES: usize = 8 * 1024;
const STORAGE_FIELD_BYTES: usize = 512;
const BUFFERED_RECORDS: usize = 256;

pub(crate) fn init(dir: Option<PathBuf>) -> Option<LogFile> {
    let file = dir.map(LogFile::open).transpose();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn,nt_engine=info".into());
    subscriber(file.as_ref().ok().and_then(Option::as_ref), filter).init();
    match file {
        Ok(file) => file,
        Err(error) => {
            tracing::warn!(%error, "could not open the desktop log file");
            None
        }
    }
}

fn subscriber(file: Option<&LogFile>, filter: EnvFilter) -> impl tracing::Subscriber {
    let writer = file.map(|file| {
        let sender = file.sender.clone();
        move || Record {
            sender: sender.clone(),
            bytes: Vec::new(),
        }
    });
    let trackers = writer.clone().map(|writer| {
        fmt::layer()
            .with_ansi(false)
            .with_writer(writer)
            .with_filter(filter::filter_fn(|metadata| {
                metadata.target() == TRACKER_TARGET
            }))
    });
    let storage_loss = writer.map(|writer| {
        fmt::layer()
            .with_ansi(false)
            .with_writer(writer)
            .fmt_fields(StorageLossFields)
            .with_filter(filter::filter_fn(|metadata| {
                metadata.target() == STORAGE_LOSS_TARGET
                    && *metadata.level() <= tracing::Level::WARN
            }))
    });
    Registry::default()
        .with(filter)
        .with(fmt::layer())
        .with(trackers)
        .with(storage_loss)
}

/// Bound the free-form storage fields so the operation and OS code fit the file record.
struct StorageLossFields;

impl<'writer> fmt::FormatFields<'writer> for StorageLossFields {
    fn format_fields<R: RecordFields>(
        &self,
        writer: Writer<'writer>,
        fields: R,
    ) -> std_fmt::Result {
        let mut visitor = StorageLossVisitor(DefaultVisitor::new(writer, true));
        fields.record(&mut visitor);
        visitor.0.finish()
    }
}

struct StorageLossVisitor<'writer>(DefaultVisitor<'writer>);

impl Visit for StorageLossVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std_fmt::Debug) {
        let name = field.name();
        if !matches!(
            name,
            "name" | "error" | "path" | "relative_path" | "root_error"
        ) {
            self.0.record_debug(field, value);
            return;
        }
        let rendered = format!("{value:?}");
        const ELLIPSIS: &str = "…";
        let limit = STORAGE_FIELD_BYTES - ELLIPSIS.len();
        if rendered.len() <= STORAGE_FIELD_BYTES {
            self.0.record_debug(field, &format_args!("{rendered}"));
        } else if name == "path" {
            let start = rendered.ceil_char_boundary(rendered.len() - limit);
            self.0
                .record_debug(field, &format_args!("{ELLIPSIS}{}", &rendered[start..]));
        } else {
            let end = rendered.floor_char_boundary(limit);
            self.0
                .record_debug(field, &format_args!("{}{ELLIPSIS}", &rendered[..end]));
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
            return Err(io::Error::other("desktop log record too long"));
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
            .name("nt-desktop-log".into())
            .spawn(move || {
                if let Err(error) = write_records(&path, file, size, receiver) {
                    tracing::warn!(%error, "could not write the desktop log file");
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
    fn writes_storage_loss_warnings_and_keeps_the_file_target_allowlist() {
        let dir = tempfile::tempdir().unwrap();
        let file = LogFile::open(dir.path().to_owned()).unwrap();
        tracing::subscriber::with_default(subscriber(Some(&file), "info".into()), || {
            tracing::warn!(target: "nt_session::storage_loss", "save drive disconnected");
            tracing::error!(target: "nt_session::storage_loss", "save drive error");
            tracing::info!(target: "nt_session::storage_loss", "save drive info");
            tracing::warn!(target: "nt_session::trackers::failure", "tracker request failed");
            tracing::warn!(target: "nt_session::webseed", "web seed request failed");
            tracing::warn!(target: "nt_engine", "engine warning");
        });
        file.stop();

        let log = fs::read_to_string(dir.path().join("nertorrent.log")).unwrap();
        assert!(log.contains("save drive disconnected"), "{log}");
        assert!(log.contains("save drive error"), "{log}");
        assert!(log.contains("tracker request failed"), "{log}");
        assert_eq!(log.lines().count(), 3, "{log}");
    }

    #[test]
    fn writes_storage_loss_diagnostics_with_an_oversized_path() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let file = LogFile::open(dir.path().to_owned())?;
        let component = format!("\\{}", "界".repeat(80));
        let path = format!("C:{}\\downloads", component.repeat(40));
        assert!(path.len() > RECORD_BYTES);
        tracing::subscriber::with_default(subscriber(Some(&file), "warn".into()), || {
            tracing::warn!(
                target: STORAGE_LOSS_TARGET,
                name = %"payload",
                operation = "stat",
                error = %"file 1: device disconnected",
                raw_os_error = Some(1167_i32),
                relative_path = ?path,
                root_error = ?path,
                path = %path,
                "the save location is unavailable"
            );
        });
        file.stop();

        let log = fs::read_to_string(dir.path().join("nertorrent.log"))?;
        assert!(log.contains("the save location is unavailable"), "{log}");
        assert!(log.contains("operation=\"stat\""), "{log}");
        assert!(log.contains("raw_os_error=1167"), "{log}");
        assert!(log.contains("relative_path=\"C:"), "{log}");
        assert!(log.contains("root_error=\"C:"), "{log}");
        assert!(log.contains("path=…界"), "{log}");
        assert!(log.ends_with("\\downloads\n"), "{log}");
        assert!(log.len() <= RECORD_BYTES);
        Ok(())
    }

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
