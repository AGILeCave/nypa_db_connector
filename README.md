# nypa_db_connector
A Bevy plugin to connect to a NYPA db

```rust
use nypa_db_connector::{
    FlatFileFormat, NypaDbClientPlugin, NypaDbPrerecordedSource,
};

// Connect to live sockets, with no prerecorded startup fallback.
app.add_plugins(NypaDbClientPlugin::new(None));

// If no live sockets connect at startup, replay a file on each assigned stream.
app.add_plugins(NypaDbClientPlugin::new([
    NypaDbPrerecordedSource::new(
        "capture_1.bin",
        FlatFileFormat::F32 { variable_count: 128 },
    )
    .with_stream_id(1),
    NypaDbPrerecordedSource::new(
        "capture_2.bin",
        FlatFileFormat::SentinelF64 { variable_count: 64 },
    )
    .with_stream_id(2)
    // Emit one timestep, skip three, then emit the next.
    .with_skip(3),
]));
```

Each file has its own format, variable count, and skip setting. It can emit one frame per Bevy
update and loops independently.
Timestamps are carried through in the frames. `NypaDbFramesChanged` reports the assigned stream ID.
If you omit `with_stream_id`, the file uses stream `0`. If several files target the same stream,
the last one wins. An open or read error affects only that file.
`NypaDbClientPlugin::new(Some(source))` still registers one file.

The current source is queryable through `NYPADBLink::mode()`. Observe
`NypaDbConnectionModeChanged` to update UI or graphics whenever it changes. Live sockets always
take priority. Prerecorded files start only during startup. Losing the last live connection
changes the mode to `Idle`.

Each frame and `NypaDbFramesChanged` event also includes a `NypaDbFrameSource`. Its variants
distinguish `LiveDb`, `RecordedDb`, `FlatFileFallback`, and `Idle` content. `Idle` is the default for
a frame that has not received content yet; connection-level transitions to idle remain observable
through `NypaDbConnectionModeChanged`.

DB frames and change events also expose `NypaDbFrameStatus`, decoded from timestamp bits 60-62.
The status distinguishes data from waiting, unaligned, unavailable, stopped, disconnected, and
internal-error heartbeats. A non-data heartbeat has an `Idle` frame source even when the server
repeats its last payload for compatibility; use `status`, rather than payload length, to determine
whether current content is available.
The `recording` flag on frames and change events also applies to heartbeats. It lets a UI
recognize a replay `TimeUnavailable` heartbeat while following the latest DB timestamp.

`NYPADBLink::streams` is indexed by stream id: content for stream `n` is always stored at
`streams[n]`. Gaps between published stream ids are retained as slots containing an `Idle` frame.

```rust
use bevy::prelude::*;
use nypa_db_connector::{
    NYPADBLink, NypaDbConnectionModeChanged,
};

fn current_mode(link: Res<NYPADBLink>) {
    println!("NYPA DB mode: {:?}", link.mode());
}

fn mode_changed(change: On<NypaDbConnectionModeChanged>) {
    println!("NYPA DB mode: {:?} -> {:?}", change.previous, change.current);
}

app.add_observer(mode_changed);
```

Variable and replay control share a separate plugin. It uses NYPA DB's JSON-RPC CnC endpoint and queues
requests on a worker thread so Bevy systems do not block on HTTP.

Replay controls are server-wide. With `NypaDbControlPlugin` installed, button systems can
trigger `NypaDbReplayRequest` through `Commands`. The same operations are available as
methods on `NypaDbControl`.

```rust
use bevy::prelude::*;
use nypa_db_connector::{NypaDbRegionSummary, NypaDbReplayRequest};

fn refresh_recordings(mut commands: Commands) {
    commands.trigger(NypaDbReplayRequest::ListRegions { limit: 20 });
}

fn jump_to_end(region: &NypaDbRegionSummary, commands: &mut Commands) {
    if let Some(timestamp_microseconds) = region.end_time_microseconds {
        commands.trigger(NypaDbReplayRequest::SeekReplayTime { timestamp_microseconds });
    }
}
```

Observe `NypaDbRegionsListed` for sealed recordings and the optional active recording and warning.
Activate a sealed region with `ReplayRegion`. For scrubbing and jumps, send absolute simulation
timestamps in microseconds, using the advertised start or end for jumps. Activate and seek both
leave playback paused. Consecutive pending seeks are coalesced, so send the final target on drag
release. Use `StartReplayPlayback` and `StopReplayPlayback` for Play and Pause,
`SetReplaySpeed` with a signed multiplier for speed and direction, and `ReturnToLive` for
the Recorded button.

Use `SetRegionPreserved { id, preserved }` to preserve or unpreserve a sealed recording and
`DeleteRegion { id }` to delete it permanently. The DB rejects deletion of preserved or
currently selected recordings. Refresh the list after a successful change to pick up the
server's current state.

Observe `NypaDbReplayCompleted` for command acknowledgments and `NypaDbReplayError` for
failures. An acknowledgment reflects the command the server accepted. Other controllers can
change playback, so use the latest DB frame timestamp for the playhead when the user is
outside an active drag.

For a selected sealed ROI, trigger `GetRegion { id }` and observe
`NypaDbRegionDetails`. Match `recording.id` to the current selection when the reply arrives,
and draw non-interactive dots for points with a `timestamp_microseconds` value.

For New ROI, trigger `StartRegion { name }` with the UI-generated name and observe
`NypaDbRegionStarted` for the server-assigned ID. Trigger `EndRegion` to stop the capture.
Its `NypaDbReplayCompleted` event acknowledges the stop request. Refresh with `ListRegions`
and wait for the ID to appear in the sealed list before offering replay.
The corresponding `NypaDbControl` methods are `get_region`, `start_region`, and `end_region`.

```rust
use nypa_db_connector::{
    NypaDbControl, NypaDbControlPlugin, NypaDbSetVariableOptions, NypaDbVariableUpdate,
    NypaDbVariables,
};

app.add_plugins(NypaDbControlPlugin::default());

fn load_variables(control: Res<NypaDbControl>) {
    let _ = control.request_variables(0);
}

fn change_gain(control: Res<NypaDbControl>) {
    let _ = control.set_variable(0, "example_gain", 2.5);
}

fn clear_one_fault(control: Res<NypaDbControl>) {
    // Writes only this variable to zero and marks the request as a reset, so it cannot
    // automatically trigger another ROI. Other variables in stream 0 are unchanged.
    let _ = control.reset_variable(0, "breaker_fault");
}

fn reset_stream(control: Res<NypaDbControl>) {
    // Restores every variable in stream 0 to its configured initial value.
    let _ = control.reset_variables(0);
}

fn change_operating_state(control: Res<NypaDbControl>) {
    // Tuples are accepted for concise, inline batches.
    let _ = control.set_variables(
        0,
        [("state_breaker", 1.0), ("state_setpoint", 0.75)],
    );

    // The named type is convenient when updates are assembled dynamically.
    let updates = vec![NypaDbVariableUpdate {
        name: "state_setpoint".into(),
        value: 0.5,
    }];
    let _ = control.set_variables(0, updates);
}

fn change_gain_and_record(control: Res<NypaDbControl>) {
    let _ = control.set_variable_with_options(
        0,
        "example_gain",
        2.5,
        NypaDbSetVariableOptions::start_region("gain step"),
    );
}

fn draw_variables(variables: Res<NypaDbVariables>) {
    if let Some(gain) = variables.variable(0, "example_gain") {
        // Render a slider/toggle from gain.semantic, gain.min, gain.max, and gain.value.
    }
}
```

Use `set_variable` when zero is an ordinary operating value. Use `reset_variable` when zero means
"clear/reset" so the request is marked as a reset and does not automatically start another ROI.
`reset_variable` changes only the named variable; `reset_variables` restores every variable in the
stream to its configured initial value, which is not necessarily zero.

Fault behavior and variable activation are available through `NypaDbFaultPlugin`. Add `FaultArea`
to world entities that can be faulted, add one `FaultSpawnSource` where fault throws should start,
then trigger a throw at a target fault area. `FaultRequested` is present from when the activation
is queued until that write completes. `Faulted` reflects the latest DB value. Faults remain
active by default until you add `FaultClearRequested` to reset that fault's variable to zero
without resetting any other variable in its stream. Configure an automatic clear with
`FaultArea::with_auto_reset_after`.

The moving throw entity has a public `FaultThrow` component; observe that component being added to
attach your own model, lights, particles, or audio. Content attached as a child follows the
library-managed arc and is despawned with the throw on impact.

```rust
use bevy::gltf::GltfAssetLabel;
use bevy::prelude::*;
use nypa_db_connector::{
    FaultArea, FaultClearRequested, FaultSpawnSource, FaultThrow, NypaDbControlPlugin,
    NypaDbFaultPlugin, NypaDbFaultTrigger, NypaDbSetVariableOptions,
};

app.add_plugins((NypaDbControlPlugin::default(), NypaDbFaultPlugin));
app.add_observer(attach_fault_throw_visual);

fn attach_fault_throw_visual(
    add: On<Add, FaultThrow>,
    mut commands: Commands,
    assets: Res<AssetServer>,
) {
    let scene = assets.load(GltfAssetLabel::Scene(0).from_asset("models/my_fault.glb"));
    commands.entity(add.entity).with_children(|parent| {
        parent.spawn((
            SceneRoot(scene),
            Transform::from_scale(Vec3::splat(1.2)),
        ));
    });
}

commands.spawn((FaultSpawnSource, Transform::from_xyz(0.0, 1.5, 0.0)));

let fault = commands
    .spawn((
        FaultArea::variable_with_options(
            0,
            "example_fault",
            NypaDbSetVariableOptions::start_region("example fault"),
        ),
        Transform::from_xyz(2.0, 0.0, 0.0),
    ))
    .id();

commands.trigger(NypaDbFaultTrigger { target: fault });

// Call this later, once the fault is active.
fn clear_fault(commands: &mut Commands, fault: Entity) {
    commands.entity(fault).insert(FaultClearRequested);
}
```

## Connector diagnostics

Add `NypaDbLoggingPlugin` to opt into rotating, plain-text connector logs. Give each
app its own name using letters, numbers, dashes, or underscores.

```rust
use nypa_db_connector::NypaDbLoggingPlugin;

app.add_plugins(NypaDbLoggingPlugin::new("nypa_asset_view"));
```

In a Tephrite app, add it in the user plugin's `build` method where the logic
process installs the connector plugins. Add it before `NypaDbClientPlugin` to
capture socket discovery and fallback errors during startup. The connector writes
these diagnostics directly to the file. Bevy's filters and `RUST_LOG` still govern
the app's terminal output.

On macOS, files are under `~/Library/Logs/<app-name>/`. On Linux they are under
`$XDG_STATE_HOME/<app-name>/logs/` (typically `~/.local/state/<app-name>/logs/`), and on
Windows under `%LOCALAPPDATA%\<app-name>\logs\`. The `NypaDbLogDirectory` resource
exposes the resolved path.

Logs rotate at 2 MiB and retain the five newest files. An older file still in use by a
running instance is eligible for cleanup after that instance closes it. For a fault
report, attach the `connector-*.log` files covering the incident. They include UTC
timestamps, fault trigger and block reasons, request IDs, queue and RPC timings,
DB errors, and publisher connection changes.
