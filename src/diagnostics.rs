use std::{
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::Instant,
};

use bevy::prelude::*;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::NypaDbConnectionModeChanged;

const LOG_BYTES: u64 = 2 * 1024 * 1024;
const LOG_FILES: usize = 5;
const LOG_QUEUE_CAPACITY: usize = 512;
const FILE_PREFIX: &str = "connector-";

/// Opt in to rotating NYPA DB connector diagnostics.
pub struct NypaDbLoggingPlugin {
    app_name: String,
}

impl NypaDbLoggingPlugin {
    /// The app name becomes a directory name. Use ASCII letters, numbers, dashes or underscores.
    pub fn new(app_name: impl Into<String>) -> Self {
        Self {
            app_name: app_name.into(),
        }
    }
}

/// Directory containing the connector's plain-text diagnostics.
#[derive(Resource, Debug, Clone)]
pub struct NypaDbLogDirectory(pub PathBuf);

impl Plugin for NypaDbLoggingPlugin {
    fn build(&self, app: &mut App) {
        let result = user_log_directory(&self.app_name)
            .and_then(|directory| install_file_logging(app, directory));
        match result {
            Ok(()) => {
                let diagnostics = app.world().resource::<Diagnostics>();
                diagnostics.info(
                    "logging",
                    format_args!(
                        "started app={} connector_version={} pid={}",
                        self.app_name,
                        env!("CARGO_PKG_VERSION"),
                        std::process::id(),
                    ),
                );
            }
            Err(error) => warn!("Could not start NYPA DB connector file logging: {error}"),
        }
    }
}

fn install_file_logging(app: &mut App, directory: PathBuf) -> io::Result<()> {
    app.init_resource::<Diagnostics>();
    let writer = LogWriter::spawn(directory.clone())?;
    if app.world().resource::<Diagnostics>().0.set(writer).is_ok() {
        app.insert_resource(NypaDbLogDirectory(directory));
        app.add_observer(log_connection_mode);
    }
    Ok(())
}

#[derive(Clone, Default, Resource)]
pub(crate) struct Diagnostics(Arc<OnceLock<LogWriter>>);

impl Diagnostics {
    pub(crate) fn info(&self, target: &str, message: fmt::Arguments<'_>) {
        self.record("INFO", target, message);
    }

    pub(crate) fn warn(&self, target: &str, message: fmt::Arguments<'_>) {
        self.record("WARN", target, message);
    }

    fn record(&self, level: &str, target: &str, message: fmt::Arguments<'_>) {
        if let Some(writer) = self.0.get() {
            writer.send(format_line(level, target, message));
        }
    }

    pub(crate) fn rpc_finished(
        &self,
        id: u64,
        queued_at: Instant,
        started: Instant,
        request: fmt::Arguments<'_>,
        error: Option<&str>,
    ) {
        let queue_ms = started.duration_since(queued_at).as_millis();
        let rpc_ms = started.elapsed().as_millis();
        if let Some(error) = error {
            self.warn("control", format_args!(
                "rpc_failed request_id={id} {request} queue_ms={queue_ms} rpc_ms={rpc_ms} error={error}",
            ));
        } else {
            self.info(
                "control",
                format_args!(
                    "rpc_succeeded request_id={id} {request} queue_ms={queue_ms} rpc_ms={rpc_ms}",
                ),
            );
        }
    }
}

fn log_connection_mode(change: On<NypaDbConnectionModeChanged>, diagnostics: Res<Diagnostics>) {
    diagnostics.info(
        "publisher",
        format_args!(
            "connection_mode previous={:?} current={:?}",
            change.previous, change.current,
        ),
    );
}

fn format_line(level: &str, target: &str, message: fmt::Arguments<'_>) -> String {
    let timestamp = OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_default();
    let thread = thread::current();
    let thread_name = thread.name().unwrap_or("unnamed");
    let message = message
        .to_string()
        .replace('\r', "\\r")
        .replace('\n', "\\n");
    format!(
        "{timestamp} level={level} thread={thread_name} target=nypa_db_connector::{target} {message}\n"
    )
}

fn user_log_directory(app_name: &str) -> io::Result<PathBuf> {
    if app_name.is_empty()
        || !app_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid app name",
        ));
    }

    let directory = if cfg!(target_os = "macos") {
        dirs::home_dir().map(|home| home.join("Library/Logs").join(app_name))
    } else {
        dirs::state_dir()
            .or_else(dirs::data_local_dir)
            .map(|base| base.join(app_name).join("logs"))
    };
    directory
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "user log directory unavailable"))
}

struct LogWriter {
    sender: Option<SyncSender<String>>,
    worker: Option<JoinHandle<()>>,
    dropped: Arc<AtomicUsize>,
}

impl LogWriter {
    fn spawn(directory: PathBuf) -> io::Result<Self> {
        let mut log = RotatingLog::open(directory, LOG_BYTES, LOG_FILES)?;
        let (sender, receiver) = mpsc::sync_channel::<String>(LOG_QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicUsize::new(0));
        let worker_dropped = dropped.clone();
        let worker = thread::Builder::new()
            .name("nypa-db-log".into())
            .spawn(move || {
                let report_drops = |log: &mut RotatingLog| {
                    let count = worker_dropped.swap(0, Ordering::Relaxed);
                    if count > 0 {
                        log.write(&format_line(
                            "WARN",
                            "logging",
                            format_args!("dropped_entries={count}"),
                        ))?;
                    }
                    Ok::<_, io::Error>(())
                };
                let result = (|| {
                    while let Ok(line) = receiver.recv() {
                        report_drops(&mut log)?;
                        log.write(&line)?;
                    }
                    report_drops(&mut log)
                })();
                if let Err(error) = result {
                    eprintln!("NYPA DB file logging stopped: {error}");
                }
            })?;
        Ok(Self {
            sender: Some(sender),
            worker: Some(worker),
            dropped,
        })
    }

    fn send(&self, line: String) {
        if let Some(sender) = &self.sender
            && matches!(sender.try_send(line), Err(TrySendError::Full(_)))
        {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Drop for LogWriter {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

struct RotatingLog {
    directory: PathBuf,
    file: File,
    bytes: u64,
    max_bytes: u64,
    file_count: usize,
}

impl RotatingLog {
    fn open(directory: PathBuf, max_bytes: u64, file_count: usize) -> io::Result<Self> {
        fs::create_dir_all(&directory)?;
        let file = open_segment(&directory)?;
        prune_segments(&directory, file_count)?;
        Ok(Self {
            directory,
            file,
            bytes: 0,
            max_bytes,
            file_count,
        })
    }

    fn write(&mut self, line: &str) -> io::Result<()> {
        let line = if line.len() as u64 > self.max_bytes {
            let end = line.floor_char_boundary(self.max_bytes as usize - 1);
            &line[..end]
        } else {
            line
        };
        let add_newline = !line.ends_with('\n');
        let bytes = line.len() as u64 + u64::from(add_newline);
        if self.bytes + bytes > self.max_bytes {
            self.file = open_segment(&self.directory)?;
            self.bytes = 0;
            prune_segments(&self.directory, self.file_count)?;
        }
        self.file.write_all(line.as_bytes())?;
        if add_newline {
            self.file.write_all(b"\n")?;
        }
        self.bytes += bytes;
        Ok(())
    }
}

fn open_segment(directory: &Path) -> io::Result<File> {
    let timestamp = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let path = directory.join(format!(
        "{FILE_PREFIX}{timestamp:020}-{}-{:016x}.log",
        std::process::id(),
        rand::random::<u64>(),
    ));
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.lock()?;
    Ok(file)
}

fn prune_segments(directory: &Path, file_count: usize) -> io::Result<()> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_type()?.is_file() && entry.file_name().to_str().is_some_and(is_log_segment) {
            paths.push(entry.path());
        }
    }
    paths.sort_unstable();
    for path in paths.iter().rev().skip(file_count) {
        // Keep the current file of any other running app instance.
        if let Ok(file) = OpenOptions::new().read(true).write(true).open(path)
            && file.try_lock().is_ok()
            && let Err(error) = fs::remove_file(path)
            && error.kind() != io::ErrorKind::NotFound
        {
            eprintln!(
                "Could not remove old NYPA DB log {}: {error}",
                path.display()
            );
        }
    }
    Ok(())
}

fn is_log_segment(name: &str) -> bool {
    let Some(parts) = name
        .strip_prefix(FILE_PREFIX)
        .and_then(|name| name.strip_suffix(".log"))
    else {
        return false;
    };
    let mut parts = parts.splitn(3, '-');
    matches!(
        (parts.next(), parts.next(), parts.next()),
        (Some(timestamp), Some(pid), Some(nonce))
            if timestamp.len() == 20
                && timestamp.bytes().all(|byte| byte.is_ascii_digit())
                && pid.parse::<u32>().is_ok()
                && nonce.len() == 16
                && nonce.bytes().all(|byte| byte.is_ascii_hexdigit())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connector_logging_runs_with_an_existing_subscriber_and_captures_connector_events() {
        use bevy::log::{tracing, tracing_subscriber};

        let directory = std::env::temp_dir().join(format!(
            "nypa-db-connector-log-test-{:016x}",
            rand::random::<u64>(),
        ));
        let mut app = App::new();
        app.init_resource::<Diagnostics>();
        let earlier_worker = app.world().resource::<Diagnostics>().clone();
        let subscriber = tracing_subscriber::fmt().with_writer(io::sink).finish();
        tracing::subscriber::with_default(subscriber, || {
            install_file_logging(&mut app, directory.clone()).unwrap();
            info!("app message");
            earlier_worker.info("control", format_args!("connector request"));
            app.world_mut().trigger(NypaDbConnectionModeChanged {
                previous: crate::NypaDbConnectionMode::Idle,
                current: crate::NypaDbConnectionMode::Streaming,
            });
        });
        assert_eq!(app.world().resource::<NypaDbLogDirectory>().0, directory);
        drop(earlier_worker);
        drop(app);

        let path = fs::read_dir(&directory)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let contents = fs::read_to_string(path).unwrap();
        assert!(contents.contains("connector request"));
        assert!(contents.contains("connection_mode previous=Idle current=Streaming"));
        assert!(!contents.contains("app message"));
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn rotating_logs_keep_recent_segments_and_preserve_other_files() {
        let directory = std::env::temp_dir().join(format!(
            "nypa-db-logging-test-{:016x}",
            rand::random::<u64>(),
        ));
        let mut log = RotatingLog::open(directory.clone(), 8, 2).unwrap();
        let other_file = directory.join("connector-notes.log");
        fs::write(&other_file, "notes").unwrap();
        let other_instance = open_segment(&directory).unwrap();
        for line in ["first\n", "second\n", "third\n", "fourth\n"] {
            log.write(line).unwrap();
        }

        let segments = || {
            let mut paths: Vec<_> = fs::read_dir(&directory)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| is_log_segment(path.file_name().unwrap().to_str().unwrap()))
                .collect();
            paths.sort_unstable();
            paths
        };
        assert_eq!(segments().len(), 3);
        drop(other_instance);
        prune_segments(&directory, 2).unwrap();
        let retained: Vec<_> = segments()
            .iter()
            .map(|path| fs::read_to_string(path).unwrap())
            .collect();
        assert_eq!(retained, ["third\n", "fourth\n"]);
        assert_eq!(fs::read_to_string(other_file).unwrap(), "notes");
        drop(log);
        fs::remove_dir_all(directory).unwrap();
    }
}
