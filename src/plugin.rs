use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use bevy::prelude::*;

use crate::{
    DataFrame, FlatFileFormat, NypaDbFrameSource, NypaDbFrameStatus,
    diagnostics::Diagnostics,
    discovery::{find_publisher_sockets, stream_id_from_socket_path},
    flat_file::{FlatFileRead, FlatFileReplay},
    socket::{ReaderEventKind, ReaderHandle, spawn_reader},
};

/// Configuration for the optional prerecorded fallback used during startup.
#[derive(Clone, Debug)]
pub struct NypaDbPrerecordedSource {
    pub path: PathBuf,
    pub format: FlatFileFormat,
    pub stream_id: usize,
    /// Number of complete timesteps to discard between emitted timesteps.
    pub skip: usize,
}

impl NypaDbPrerecordedSource {
    /// Replay one stream from a flat file, advancing one timestep per Bevy update.
    ///
    /// Frames default to stream `0`. Use [`Self::with_stream_id`] to assign the fallback to a
    /// different stream.
    pub fn new(path: impl Into<PathBuf>, format: FlatFileFormat) -> Self {
        Self {
            path: path.into(),
            format,
            stream_id: 0,
            skip: 0,
        }
    }

    /// Set the stream id assigned to frames from this source.
    pub fn with_stream_id(mut self, stream_id: usize) -> Self {
        self.stream_id = stream_id;
        self
    }

    /// Set the number of complete timesteps discarded between emitted timesteps.
    pub fn with_skip(mut self, skip: usize) -> Self {
        self.skip = skip;
        self
    }
}

#[derive(Clone, Debug)]
pub struct NypaDbClientPlugin {
    prerecorded: BTreeMap<usize, NypaDbPrerecordedSource>,
}

impl NypaDbClientPlugin {
    /// Prefer live publisher sockets. If none connect at startup, replay each configured file
    /// independently on its assigned stream, using that file's format and variable count.
    ///
    /// If several sources have the same stream id, the last one in `prerecorded` wins.
    pub fn new(prerecorded: impl IntoIterator<Item = NypaDbPrerecordedSource>) -> Self {
        Self {
            prerecorded: prerecorded
                .into_iter()
                .map(|source| (source.stream_id, source))
                .collect(),
        }
    }
}

impl Plugin for NypaDbClientPlugin {
    fn build(&self, app: &mut App) {
        let diagnostics = app.world().get_resource::<Diagnostics>();
        let link = NYPADBLink::start(&self.prerecorded, diagnostics);

        app.insert_resource(link)
            .add_systems(Startup, announce_initial_connection_mode)
            .add_systems(Update, (drain_nypa_frames, check_for_source_change).chain());
    }
}

/// The source currently supplying NYPA DB frames.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum NypaDbConnectionMode {
    /// One or more publisher sockets are connected.
    Streaming,
    /// One or more startup fallback files are open for replay.
    Prerecorded,
    /// No frame source is currently available.
    #[default]
    Idle,
}

/// Triggered whenever the active frame source mode changes.
#[derive(Clone, Copy, Debug, Event, Eq, PartialEq)]
pub struct NypaDbConnectionModeChanged {
    pub previous: NypaDbConnectionMode,
    pub current: NypaDbConnectionMode,
}

#[derive(Resource)]
pub struct NYPADBLink {
    /// Frame slots indexed by publisher stream id. Missing ids contain an idle frame.
    pub streams: Vec<PerStreamContent>,
    source: NypaDbSourceState,
    stop: Arc<AtomicBool>,
    last_check: Instant,
}

impl NYPADBLink {
    fn start(
        prerecorded: &BTreeMap<usize, NypaDbPrerecordedSource>,
        diagnostics: Option<&Diagnostics>,
    ) -> Self {
        let stop = Arc::new(AtomicBool::default());
        let streams = connect_socket_streams(stop.clone(), diagnostics);

        if !streams.is_empty() {
            return Self {
                streams,
                source: NypaDbSourceState::Streaming,
                stop,
                last_check: Instant::now(),
            };
        }
        Self::start_prerecorded(prerecorded, stop, diagnostics)
    }

    fn start_prerecorded(
        configs: &BTreeMap<usize, NypaDbPrerecordedSource>,
        stop: Arc<AtomicBool>,
        diagnostics: Option<&Diagnostics>,
    ) -> Self {
        let mut replays = BTreeMap::new();
        for (&stream_id, config) in configs {
            match FlatFileReplay::open(&config.path, config.format, config.skip) {
                Ok(replay) => {
                    replays.insert(stream_id, replay);
                }
                Err(err) => {
                    publisher_warning(
                        diagnostics,
                        format_args!(
                            "NYPA DB stream {stream_id} prerecorded file open failed: {err}"
                        ),
                    );
                }
            }
        }
        if replays.is_empty() {
            return Self::idle(stop);
        }

        Self {
            streams: index_streams(replays.keys().copied().map(idle_stream)),
            source: NypaDbSourceState::Prerecorded(replays),
            stop,
            last_check: Instant::now(),
        }
    }

    fn idle(stop: Arc<AtomicBool>) -> Self {
        Self {
            streams: vec![],
            source: NypaDbSourceState::Idle,
            stop,
            last_check: Instant::now(),
        }
    }

    /// Return the source currently supplying frames.
    pub fn mode(&self) -> NypaDbConnectionMode {
        match self.source {
            NypaDbSourceState::Streaming => NypaDbConnectionMode::Streaming,
            NypaDbSourceState::Prerecorded(_) => NypaDbConnectionMode::Prerecorded,
            NypaDbSourceState::Idle => NypaDbConnectionMode::Idle,
        }
    }

    fn replace_with_idle(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.stop = Arc::new(AtomicBool::default());
        self.streams.clear();
        self.source = NypaDbSourceState::Idle;
        self.last_check = Instant::now();
    }
}

impl Drop for NYPADBLink {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

/// Latest published DB frame content for one publisher stream.
pub struct PerStreamContent {
    /// Publisher stream id.
    pub stream_id: usize,
    pub frame: DataFrame,
    /// Internal handle to reader thread.
    handle: Option<ReaderHandle>,
}

/// Sent when `PerStreamContent` changed.
#[derive(Clone, Debug, Event)]
pub struct NypaDbFramesChanged {
    /// Publisher stream id.
    pub stream_id: usize,
    /// New time.
    pub timestamp_us: u64,
    /// Origin of the new frame's content.
    pub source: NypaDbFrameSource,
    /// The DB publisher marked this frame or heartbeat as recorded playback.
    pub recording: bool,
    /// Whether the update contains data or reports an availability condition.
    pub status: NypaDbFrameStatus,
}

enum NypaDbSourceState {
    Streaming,
    Prerecorded(BTreeMap<usize, FlatFileReplay>),
    Idle,
}

fn publisher_warning(diagnostics: Option<&Diagnostics>, message: std::fmt::Arguments<'_>) {
    warn!("{message}");
    if let Some(diagnostics) = diagnostics {
        diagnostics.warn("publisher", message);
    }
}

fn connect_socket_streams(
    stop: Arc<AtomicBool>,
    diagnostics: Option<&Diagnostics>,
) -> Vec<PerStreamContent> {
    let sockets = match find_publisher_sockets() {
        Ok(sockets) => sockets,
        Err(err) => {
            publisher_warning(
                diagnostics,
                format_args!("NYPA DB publisher discovery failed: {err}"),
            );
            return vec![];
        }
    };

    let connected = sockets
        .into_iter()
        .filter_map(|path| {
            let stream_id = stream_id_from_socket_path(&path)?;
            let handle = match spawn_reader(stop.clone(), path) {
                Ok(reader) => reader,
                Err(err) => {
                    publisher_warning(
                        diagnostics,
                        format_args!("NYPA DB stream {stream_id} connect failed: {err}"),
                    );
                    return None;
                }
            };
            Some(PerStreamContent {
                stream_id,
                frame: DataFrame::default(),
                handle: Some(handle),
            })
        })
        .collect::<Vec<_>>();

    index_streams(connected)
}

fn index_streams(streams: impl IntoIterator<Item = PerStreamContent>) -> Vec<PerStreamContent> {
    let mut indexed = Vec::new();

    for stream in streams {
        let stream_id = stream.stream_id;
        while indexed.len() <= stream_id {
            indexed.push(idle_stream(indexed.len()));
        }
        indexed[stream_id] = stream;
    }

    indexed
}

fn idle_stream(stream_id: usize) -> PerStreamContent {
    PerStreamContent {
        stream_id,
        frame: DataFrame::default(),
        handle: None,
    }
}

fn announce_initial_connection_mode(link: Res<NYPADBLink>, mut commands: Commands) {
    let current = link.mode();
    if current != NypaDbConnectionMode::Idle {
        commands.trigger(NypaDbConnectionModeChanged {
            previous: NypaDbConnectionMode::Idle,
            current,
        });
    }
}

fn check_for_source_change(
    mut link: ResMut<NYPADBLink>,
    mut commands: Commands,
    diagnostics: Option<Res<Diagnostics>>,
) {
    let now = Instant::now();
    if now.duration_since(link.last_check).as_secs_f32() < 1.0 {
        return;
    }
    link.last_check = now;

    match link.mode() {
        NypaDbConnectionMode::Prerecorded | NypaDbConnectionMode::Idle => {
            let candidate_stop = Arc::new(AtomicBool::default());
            let streams = connect_socket_streams(candidate_stop.clone(), diagnostics.as_deref());
            if streams.is_empty() {
                return;
            }

            let previous = link.mode();
            link.stop.store(true, Ordering::Release);
            link.stop = candidate_stop;
            link.streams = streams;
            link.source = NypaDbSourceState::Streaming;
            link.last_check = Instant::now();
            commands.trigger(NypaDbConnectionModeChanged {
                previous,
                current: NypaDbConnectionMode::Streaming,
            });
        }
        NypaDbConnectionMode::Streaming => {
            let discovered = match find_publisher_sockets() {
                Ok(sockets) => sockets,
                Err(_) => return,
            };
            let discovered_ids: HashSet<_> = discovered
                .iter()
                .filter_map(|path| stream_id_from_socket_path(path))
                .collect();
            let connected_ids: HashSet<_> = link
                .streams
                .iter()
                .filter(|stream| stream.handle.is_some())
                .map(|stream| stream.stream_id)
                .collect();

            if discovered_ids == connected_ids {
                return;
            }

            let candidate_stop = Arc::new(AtomicBool::default());
            let streams = connect_socket_streams(candidate_stop.clone(), diagnostics.as_deref());
            if streams.is_empty() {
                candidate_stop.store(true, Ordering::Release);
                link.replace_with_idle();
                commands.trigger(NypaDbConnectionModeChanged {
                    previous: NypaDbConnectionMode::Streaming,
                    current: NypaDbConnectionMode::Idle,
                });
            } else {
                link.stop.store(true, Ordering::Release);
                link.stop = candidate_stop;
                link.streams = streams;
                link.source = NypaDbSourceState::Streaming;
                link.last_check = Instant::now();
            }
        }
    }
}

fn drain_nypa_frames(
    mut link: ResMut<NYPADBLink>,
    mut commands: Commands,
    diagnostics: Option<Res<Diagnostics>>,
) {
    match link.source {
        NypaDbSourceState::Streaming => {
            drain_socket_frames(&mut link, &mut commands, diagnostics.as_deref())
        }
        NypaDbSourceState::Prerecorded(_) => {
            drain_file_frames(&mut link, &mut commands, diagnostics.as_deref())
        }
        NypaDbSourceState::Idle => {}
    }
}

fn drain_socket_frames(
    link: &mut NYPADBLink,
    commands: &mut Commands,
    diagnostics: Option<&Diagnostics>,
) {
    for stream in &mut link.streams {
        let Some(handle) = &mut stream.handle else {
            continue;
        };
        let mut disconnected = false;
        handle.drain(|event| match &event.kind {
            ReaderEventKind::Frame => {
                stream.frame.copy_from(&event.payload);
                commands.trigger(NypaDbFramesChanged {
                    stream_id: stream.stream_id,
                    timestamp_us: event.payload.stamp_us,
                    source: event.payload.source,
                    recording: event.payload.recording,
                    status: event.payload.status,
                });
            }
            ReaderEventKind::Disconnected { reason } => {
                publisher_warning(
                    diagnostics,
                    format_args!("NYPA DB stream {} disconnected: {reason}", stream.stream_id),
                );
                disconnected = true;
            }
        });
        if disconnected {
            stream.handle = None;
            stream.frame = DataFrame::default();
        }
    }

    if !link.streams.iter().any(|stream| stream.handle.is_some()) {
        link.replace_with_idle();
        commands.trigger(NypaDbConnectionModeChanged {
            previous: NypaDbConnectionMode::Streaming,
            current: NypaDbConnectionMode::Idle,
        });
    }
}

fn drain_file_frames(
    link: &mut NYPADBLink,
    commands: &mut Commands,
    diagnostics: Option<&Diagnostics>,
) {
    let NypaDbSourceState::Prerecorded(replays) = &mut link.source else {
        return;
    };

    replays.retain(|&stream_id, replay| match replay.read_next() {
        Ok(FlatFileRead::Frame(frame)) => {
            if let Some(stream) = link.streams.get_mut(stream_id) {
                stream.frame.copy_from(&frame);
                commands.trigger(NypaDbFramesChanged {
                    stream_id: stream.stream_id,
                    timestamp_us: frame.stamp_us,
                    source: frame.source,
                    recording: frame.recording,
                    status: frame.status,
                });
            }
            true
        }
        Ok(FlatFileRead::Closed) => true,
        Err(err) => {
            publisher_warning(
                diagnostics,
                format_args!("NYPA DB stream {stream_id} prerecorded file read failed: {err}"),
            );
            if let Some(stream) = link.streams.get_mut(stream_id) {
                stream.frame = DataFrame::default();
            }
            false
        }
    });

    if replays.is_empty() {
        link.replace_with_idle();
        commands.trigger(NypaDbConnectionModeChanged {
            previous: NypaDbConnectionMode::Prerecorded,
            current: NypaDbConnectionMode::Idle,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        path::Path,
        time::{SystemTime, UNIX_EPOCH},
    };

    #[derive(Resource, Default)]
    struct ObservedModeChanges(Vec<NypaDbConnectionModeChanged>);

    #[derive(Resource, Default)]
    struct ObservedFrameChanges(Vec<NypaDbFramesChanged>);

    fn record_mode_change(
        change: On<NypaDbConnectionModeChanged>,
        mut observed: ResMut<ObservedModeChanges>,
    ) {
        observed.0.push(*change);
    }

    fn record_frame_change(
        change: On<NypaDbFramesChanged>,
        mut observed: ResMut<ObservedFrameChanges>,
    ) {
        observed.0.push(change.clone());
    }

    #[test]
    fn prerecorded_builder_sets_optional_playback_values() {
        let source =
            NypaDbPrerecordedSource::new("capture.bin", FlatFileFormat::F32 { variable_count: 2 })
                .with_stream_id(7)
                .with_skip(3);

        assert_eq!(source.path, Path::new("capture.bin"));
        assert_eq!(source.stream_id, 7);
        assert_eq!(source.skip, 3);
    }

    #[test]
    fn sparse_stream_ids_keep_their_vector_indexes() {
        let streams = index_streams([PerStreamContent {
            stream_id: 2,
            frame: DataFrame {
                stamp_us: 1,
                source: NypaDbFrameSource::LiveDb,
                recording: false,
                status: NypaDbFrameStatus::Data,
                content: vec![4.0],
            },
            handle: None,
        }]);

        assert_eq!(streams.len(), 3);
        for (index, stream) in streams.iter().enumerate() {
            assert_eq!(stream.stream_id, index);
        }
        assert_eq!(streams[0].frame.source, NypaDbFrameSource::Idle);
        assert_eq!(streams[1].frame.source, NypaDbFrameSource::Idle);
        assert_eq!(streams[2].frame.source, NypaDbFrameSource::LiveDb);
        assert_eq!(streams[2].frame.content, [4.0]);
    }

    #[test]
    fn prerecorded_files_replay_independently_on_selected_streams() {
        let path = prerecorded_test_path();
        let other_path = path.with_extension("other.bin");
        let single_variable = FlatFileFormat::F32 { variable_count: 1 };
        let two_variables = FlatFileFormat::F32 { variable_count: 2 };
        fs::write(&path, bytemuck::cast_slice(&[1.25_f32, 2.5])).unwrap();
        fs::write(
            &other_path,
            bytemuck::cast_slice(&[8.0_f32, 3.0, 30.0, 9.0, 4.0, 40.0, 10.0, 5.0, 50.0]),
        )
        .unwrap();

        {
            let plugin = NypaDbClientPlugin::new([
                NypaDbPrerecordedSource::new(&other_path, two_variables).with_stream_id(7),
                NypaDbPrerecordedSource::new(&path, single_variable).with_stream_id(7),
                NypaDbPrerecordedSource::new(&other_path, two_variables)
                    .with_stream_id(2)
                    .with_skip(1),
            ]);
            let link = NYPADBLink::start_prerecorded(
                &plugin.prerecorded,
                Arc::new(AtomicBool::default()),
                None,
            );
            let mut app = App::new();
            app.insert_resource(link)
                .init_resource::<ObservedFrameChanges>()
                .add_observer(record_frame_change)
                .add_systems(Update, drain_nypa_frames);

            for (update, (other_payload, other_stamp)) in
                [([3.0, 30.0], 8_000_000), ([5.0, 50.0], 10_000_000)]
                    .into_iter()
                    .enumerate()
            {
                app.update();

                let link = app.world().resource::<NYPADBLink>();
                assert_eq!(link.streams.len(), 8);
                assert_eq!(link.streams[0].frame.source, NypaDbFrameSource::Idle);
                let changes = &app.world().resource::<ObservedFrameChanges>().0;
                assert_eq!(changes.len(), 2 * (update + 1));
                let expected = [
                    (2, other_payload.as_slice(), other_stamp),
                    (7, [2.5].as_slice(), 1_250_000),
                ];
                for (change, (stream_id, payload, stamp)) in
                    changes[2 * update..].iter().zip(expected)
                {
                    let stream = &link.streams[stream_id];
                    assert_eq!(stream.stream_id, stream_id);
                    assert_eq!(stream.frame.content, payload);
                    assert_eq!(stream.frame.stamp_us, stamp);
                    assert_eq!(stream.frame.source, NypaDbFrameSource::FlatFileFallback);
                    assert_eq!(change.stream_id, stream_id);
                    assert_eq!(change.timestamp_us, stamp);
                    assert_eq!(change.source, NypaDbFrameSource::FlatFileFallback);
                    assert_eq!(change.status, NypaDbFrameStatus::Data);
                }
            }
        }

        fs::remove_file(path).unwrap();
        fs::remove_file(other_path).unwrap();
    }

    #[test]
    fn prerecorded_file_errors_leave_other_streams_running() {
        let path = prerecorded_test_path();
        let corrupt_path = path.with_extension("corrupt.bin");
        let missing_path = path.with_extension("missing.bin");
        let format = FlatFileFormat::F32 { variable_count: 1 };
        fs::write(&path, bytemuck::cast_slice(&[1.0_f32, 2.0, 3.0, 4.0])).unwrap();
        fs::write(
            &corrupt_path,
            bytemuck::cast_slice(&[1.0_f32, 6.0, f32::NAN, 8.0]),
        )
        .unwrap();

        let plugin = NypaDbClientPlugin::new([
            NypaDbPrerecordedSource::new(missing_path, format).with_stream_id(1),
            NypaDbPrerecordedSource::new(&corrupt_path, format).with_stream_id(2),
            NypaDbPrerecordedSource::new(&path, format).with_stream_id(3),
        ]);
        let link = NYPADBLink::start_prerecorded(
            &plugin.prerecorded,
            Arc::new(AtomicBool::default()),
            None,
        );
        let mut app = App::new();
        app.insert_resource(link)
            .init_resource::<ObservedModeChanges>()
            .add_observer(record_mode_change)
            .add_systems(Update, drain_nypa_frames);

        app.update();
        assert_eq!(
            app.world().resource::<NYPADBLink>().streams[2]
                .frame
                .content,
            [6.0]
        );
        app.update();

        let link = app.world().resource::<NYPADBLink>();
        assert_eq!(link.mode(), NypaDbConnectionMode::Prerecorded);
        assert_eq!(link.streams[1].frame.source, NypaDbFrameSource::Idle);
        assert_eq!(link.streams[2].frame.source, NypaDbFrameSource::Idle);
        assert_eq!(link.streams[3].frame.content, [4.0]);
        assert!(app.world().resource::<ObservedModeChanges>().0.is_empty());

        drop(app);
        fs::remove_file(path).unwrap();
        fs::remove_file(corrupt_path).unwrap();
    }

    fn prerecorded_test_path() -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "nypa_db_connector_stream_{}_{}.bin",
            std::process::id(),
            unique
        ))
    }

    #[test]
    fn missing_prerecorded_file_is_idle() {
        let stop = Arc::new(AtomicBool::default());
        let source = NypaDbPrerecordedSource::new(
            "/a/path/that/does/not/exist/capture.bin",
            FlatFileFormat::F32 { variable_count: 2 },
        );
        let plugin = NypaDbClientPlugin::new(Some(source));
        let link = NYPADBLink::start_prerecorded(&plugin.prerecorded, stop, None);

        assert_eq!(link.mode(), NypaDbConnectionMode::Idle);
        assert!(link.streams.is_empty());
    }

    #[test]
    fn initial_non_idle_mode_is_observable() {
        let mut app = App::new();
        app.insert_resource(NYPADBLink {
            streams: vec![],
            source: NypaDbSourceState::Streaming,
            stop: Arc::new(AtomicBool::default()),
            last_check: Instant::now(),
        })
        .init_resource::<ObservedModeChanges>()
        .add_observer(record_mode_change)
        .add_systems(Startup, announce_initial_connection_mode);

        app.update();

        assert_eq!(
            app.world().resource::<ObservedModeChanges>().0,
            [NypaDbConnectionModeChanged {
                previous: NypaDbConnectionMode::Idle,
                current: NypaDbConnectionMode::Streaming,
            }]
        );
    }
}
