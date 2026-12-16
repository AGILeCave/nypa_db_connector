use std::{
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::Instant,
};

use bevy::{
    log::{BoxedLayer, tracing_subscriber::fmt as tracing_fmt},
    prelude::*,
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::NypaDbConnectionModeChanged;

const LOG_BYTES: u64 = 2 * 1024 * 1024;
const LOG_FILES: usize = 5;
const LOG_QUEUE_CAPACITY: usize = 512;
const FILE_PREFIX: &str = "connector-";

/// Opt in to rotating app logs. Add this plugin before Bevy's `LogPlugin` and
/// configure `LogPlugin::custom_layer` with [`Self::file_layer`].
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

    /// Install a plain-text mirror under Bevy's shared logging filter.
    pub fn file_layer(app: &mut App) -> Option<BoxedLayer> {
        let FileLogConfig(app_name) = app.world_mut().remove_resource::<FileLogConfig>()?;
        let result =
            user_log_directory(&app_name).and_then(|directory| install_file_layer(app, directory));
        match result {
            Ok(layer) => {
                app.add_observer(log_connection_mode);
                app.add_systems(Startup, move || {
                    info!(app = %app_name, connector_version = env!("CARGO_PKG_VERSION"), pid = std::process::id(), "NYPA DB log mirror started");
                });
                Some(layer)
            }
            Err(error) => {
                // Bevy installs the subscriber after this callback returns.
                eprintln!("Could not start NYPA DB file logging: {error}");
                None
            }
        }
    }
}

#[derive(Resource)]
struct FileLogConfig(String);

#[derive(Resource)]
struct FileLogGuard {
    _writer: Arc<LogWriter>,
}

/// Where the app's plain-text logs are stored. Inserted when logging starts successfully.
#[derive(Resource, Debug, Clone)]
pub struct NypaDbLogDirectory(pub PathBuf);

impl Plugin for NypaDbLoggingPlugin {
    fn build(&self, app: &mut App) {
        app.insert_resource(FileLogConfig(self.app_name.clone()));
    }

    fn finish(&self, app: &mut App) {
        if app.world().contains_resource::<FileLogConfig>() {
            warn!(
                "NYPA DB file logging requires NypaDbLoggingPlugin::file_layer as LogPlugin::custom_layer"
            );
        }
    }
}

fn install_file_layer(app: &mut App, directory: PathBuf) -> io::Result<BoxedLayer> {
    let writer = Arc::new(LogWriter::spawn(directory.clone())?);
    // The process-wide subscriber can outlive the app. The app owns the worker
    // so its pending file writes are drained when the app shuts down.
    let sink = Arc::downgrade(&writer);
    app.insert_resource(FileLogGuard { _writer: writer });
    app.insert_resource(NypaDbLogDirectory(directory));
    Ok(Box::new(
        tracing_fmt::layer()
            .with_ansi(false)
            .with_thread_names(true)
            .with_writer(move || LogRecord {
                sink: sink.upgrade(),
                bytes: Vec::new(),
            }),
    ))
}

struct LogRecord {
    sink: Option<Arc<LogWriter>>,
    bytes: Vec<u8>,
}

impl Write for LogRecord {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.sink.is_some() {
            self.bytes.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for LogRecord {
    fn drop(&mut self) {
        if let Some(sink) = &self.sink
            && !self.bytes.is_empty()
        {
            let line = String::from_utf8(std::mem::take(&mut self.bytes))
                .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
            sink.send(line);
        }
    }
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

pub(crate) fn log_rpc_finished(
    id: u64,
    queued_at: Instant,
    started: Instant,
    request: fmt::Arguments<'_>,
    error: Option<&str>,
) {
    let queue_ms = started.duration_since(queued_at).as_millis();
    let rpc_ms = started.elapsed().as_millis();
    if let Some(error) = error {
        warn!(target: "nypa_db_connector::control", request_id = id, queue_ms = %queue_ms, rpc_ms = %rpc_ms, error, "rpc_failed {request}");
    } else {
        info!(target: "nypa_db_connector::control", request_id = id, queue_ms = %queue_ms, rpc_ms = %rpc_ms, "rpc_succeeded {request}");
    }
}

fn log_connection_mode(change: On<NypaDbConnectionModeChanged>) {
    info!(previous = ?change.previous, current = ?change.current, "connection_mode");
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
                        let timestamp = OffsetDateTime::now_utc()
                            .format(&Rfc3339)
                            .unwrap_or_default();
                        log.write(&format!("{timestamp} WARN nypa_db_connector::diagnostics: dropped_entries={count}\n"))?;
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
    use bevy::log::{
        tracing,
        tracing_subscriber::{EnvFilter, Registry, prelude::*},
    };

    #[test]
    fn file_and_terminal_share_the_bevy_filter_for_app_and_connector_messages() {
        let directory = std::env::temp_dir().join(format!(
            "nypa-db-log-filter-test-{:016x}",
            rand::random::<u64>(),
        ));
        let mut app = App::new();
        let file_layer = install_file_layer(&mut app, directory.clone()).unwrap();
        let terminal_path = directory.join("terminal.log");
        let terminal = tracing_fmt::layer()
            .with_ansi(false)
            .with_writer(std::sync::Mutex::new(File::create(&terminal_path).unwrap()));
        // Bevy attaches custom_layer, its shared EnvFilter, then the terminal formatter.
        let subscriber = tracing::Dispatch::new(
            Registry::default()
                .with(file_layer)
                .with(EnvFilter::new("warn,test_nypa_app=info"))
                .with(terminal),
        );
        tracing::dispatcher::with_default(&subscriber, || {
            info!(target: "test_nypa_app", label = "immersive", "app info accepted");
            debug!(target: "test_nypa_app", "app debug filtered");
            info!(target: "nypa_db_connector::control", "connector info filtered");
            warn!(target: "nypa_db_connector::control", "connector warning accepted");
        });
        drop(app);
        drop(subscriber);

        let file = fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| is_log_segment(path.file_name().unwrap().to_str().unwrap()))
            .unwrap();
        for path in [file, terminal_path] {
            let contents = fs::read_to_string(path).unwrap();
            assert!(contents.contains("app info accepted"));
            assert!(contents.contains("immersive"));
            assert!(contents.contains("connector warning accepted"));
            assert!(!contents.contains("filtered"));
            assert!(!contents.contains('\x1b'));
        }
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
