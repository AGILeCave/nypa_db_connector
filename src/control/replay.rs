use std::collections::BTreeMap;

use bevy::prelude::*;
use serde::Deserialize;
use serde_json::{Value, json};

/// A server-wide replay or recording management command.
/// Trigger this event with `NypaDbControlPlugin` installed.
#[derive(Clone, Debug, Event, PartialEq)]
pub enum NypaDbReplayRequest {
    ReturnToLive,
    ListRegions {
        limit: usize,
    },
    /// Load a sealed region and its points of interest.
    GetRegion {
        id: String,
    },
    /// Start a named capture and let the server assign its ID.
    StartRegion {
        name: String,
    },
    /// Request that the active capture stop and begin sealing.
    EndRegion,
    /// Permanently delete a sealed, unpreserved region outside the current replay selection.
    DeleteRegion {
        id: String,
    },
    /// Set whether a sealed region pins its recording session.
    SetRegionPreserved {
        id: String,
        preserved: bool,
    },
    /// Select a sealed region and pause at its initial position.
    ReplayRegion {
        id: String,
    },
    /// Seek to an absolute simulation timestamp and pause playback.
    SeekReplayTime {
        timestamp_microseconds: u64,
    },
    StartReplayPlayback,
    StopReplayPlayback,
    /// A finite multiplier. Positive plays forward, negative plays in reverse.
    SetReplaySpeed {
        rate: f64,
    },
}

impl NypaDbReplayRequest {
    pub(super) fn rpc(&self) -> (&'static str, Option<Value>) {
        match self {
            Self::ReturnToLive => ("return_to_live", None),
            Self::ListRegions { limit } => ("list_regions", Some(json!({ "limit": limit }))),
            Self::GetRegion { id } => ("get_region", Some(json!({ "id": id }))),
            Self::StartRegion { name } => ("start_region", Some(json!({ "name": name }))),
            Self::EndRegion => ("end_region", None),
            Self::DeleteRegion { id } => ("delete_region", Some(json!({ "id": id }))),
            Self::SetRegionPreserved { id, preserved } => (
                "set_region_preserved",
                Some(json!({ "id": id, "preserved": preserved })),
            ),
            Self::ReplayRegion { id } => ("replay_region", Some(json!({ "id": id }))),
            Self::SeekReplayTime {
                timestamp_microseconds,
            } => (
                "seek_replay_time",
                Some(json!({ "timestamp_microseconds": timestamp_microseconds })),
            ),
            Self::StartReplayPlayback => ("start_replay_playback", None),
            Self::StopReplayPlayback => ("stop_replay_playback", None),
            Self::SetReplaySpeed { rate } => ("set_replay_speed", Some(json!({ "rate": rate }))),
        }
    }
}

/// The server acknowledged a replay or recording management command.
#[derive(Clone, Debug, Event, PartialEq)]
pub struct NypaDbReplayCompleted {
    pub request: NypaDbReplayRequest,
}

#[derive(Clone, Debug, Event, PartialEq)]
pub struct NypaDbReplayError {
    pub request: NypaDbReplayRequest,
    pub message: String,
}

/// The result of a recording list request. Sealed regions are in server order, newest first.
#[derive(Clone, Debug, Deserialize, Event, PartialEq, Eq)]
pub struct NypaDbRegionsListed {
    pub regions: Vec<NypaDbRegionSummary>,
    pub active: Option<NypaDbActiveRegion>,
    pub active_warning: Option<String>,
}

/// A sealed recording and its points of interest, returned by `get_region`.
#[derive(Clone, Debug, Deserialize, Event, PartialEq)]
pub struct NypaDbRegionDetails {
    #[serde(flatten)]
    pub recording: NypaDbRegionSummary,
    pub points_of_interest: Vec<NypaDbRegionPoi>,
}

/// The server accepted a start request and assigned this capture ID.
#[derive(Clone, Debug, Deserialize, Event, PartialEq, Eq)]
pub struct NypaDbRegionStarted {
    pub id: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct NypaDbRegionSummary {
    pub id: String,
    pub name: Option<String>,
    #[serde(default)]
    pub preserved: bool,
    /// Advertised earliest stream start.
    pub start_time_microseconds: u64,
    /// Advertised latest stream end, if a frame was recorded.
    pub end_time_microseconds: Option<u64>,
    pub stream_ids: Vec<usize>,
    pub bytes_written: u64,
    pub pretrigger_bytes: u64,
    pub stop_reasons: Vec<NypaDbRegionStopReason>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NypaDbRegionStopReason {
    User,
    MaxSize,
    MaxTime,
    Shutdown,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct NypaDbActiveRegion {
    pub id: String,
    pub name: Option<String>,
    pub state: NypaDbRegionRecordingPhase,
    pub started_source_count: usize,
    pub total_source_count: usize,
    pub start_time_microseconds: Option<u64>,
    pub max_duration_microseconds: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NypaDbRegionRecordingPhase {
    Starting,
    Recording,
    Stopping,
}

/// A manual POI saved by the server.
#[derive(Clone, Debug, Deserialize, Event, PartialEq)]
pub struct NypaDbRegionPoiCreated {
    pub region_id: String,
    pub poi: NypaDbRegionPoi,
}

/// A POI creation request that the server could not complete.
#[derive(Clone, Debug, Event, PartialEq, Eq)]
pub struct NypaDbRegionPoiError {
    pub region_id: String,
    pub timestamp_microseconds: u64,
    pub message: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct NypaDbRegionPoi {
    pub id: String,
    pub timestamp_microseconds: Option<u64>,
    pub label: String,
    pub kind: NypaDbRegionPoiKind,
    #[serde(default)]
    pub objects: Vec<NypaDbRegionPoiObject>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NypaDbRegionPoiKind {
    Manual,
    VariableTrigger,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct NypaDbRegionPoiObject {
    pub stream_id: usize,
    pub source_id: Option<usize>,
    pub internal_name: String,
    pub display_name: String,
    pub value: f32,
}
