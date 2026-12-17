use std::{
    fmt,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, Sender, TryRecvError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use bevy::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::diagnostics::Diagnostics;

mod replay;
pub use replay::{
    NypaDbActiveRegion, NypaDbRegionDetails, NypaDbRegionPoi, NypaDbRegionPoiCreated,
    NypaDbRegionPoiError, NypaDbRegionPoiKind, NypaDbRegionPoiObject, NypaDbRegionRecordingPhase,
    NypaDbRegionStarted, NypaDbRegionStopReason, NypaDbRegionSummary, NypaDbRegionsListed,
    NypaDbReplayCompleted, NypaDbReplayError, NypaDbReplayRequest,
};

const DEFAULT_CNC_ENDPOINT: &str = "http://127.0.0.1:48080";
const DEFAULT_CONTROL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct NypaDbControlPlugin {
    endpoint: String,
}

impl Default for NypaDbControlPlugin {
    fn default() -> Self {
        Self::new(DEFAULT_CNC_ENDPOINT)
    }
}

impl NypaDbControlPlugin {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
        }
    }
}

impl Plugin for NypaDbControlPlugin {
    fn build(&self, app: &mut App) {
        app.init_resource::<Diagnostics>();
        let diagnostics = app.world().resource::<Diagnostics>().clone();
        app.insert_resource(NypaDbControl::connect_with_diagnostics(
            self.endpoint.clone(),
            diagnostics,
        ));
        app.init_resource::<NypaDbVariables>();
        app.add_observer(queue_replay_request);
        app.add_systems(Update, drain_nypa_control);
    }
}

#[derive(Resource)]
pub struct NypaDbControl {
    tx: Sender<ControlRequest>,
    rx: Mutex<Receiver<ControlReply>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl NypaDbControl {
    pub fn connect(endpoint: impl Into<String>) -> Self {
        Self::connect_with_diagnostics(endpoint.into(), Diagnostics::default())
    }

    fn connect_with_diagnostics(endpoint: String, diagnostics: Diagnostics) -> Self {
        let (request_tx, request_rx) = mpsc::channel();
        let (response_tx, response_rx) = mpsc::channel();
        let worker =
            thread::spawn(move || control_worker(endpoint, request_rx, response_tx, diagnostics));

        Self {
            tx: request_tx,
            rx: Mutex::new(response_rx),
            worker: Mutex::new(Some(worker)),
        }
    }

    pub fn request_variables(&self, stream_id: usize) -> Result<(), NypaDbControlQueueError> {
        self.send(NypaDbControlOperation::GetVariables { stream_id })
    }

    pub fn set_variable(
        &self,
        stream_id: usize,
        name: impl Into<String>,
        value: f32,
    ) -> Result<(), NypaDbControlQueueError> {
        self.set_variable_with_options(stream_id, name, value, NypaDbSetVariableOptions::default())
    }

    pub fn set_variable_with_options(
        &self,
        stream_id: usize,
        name: impl Into<String>,
        value: f32,
        options: NypaDbSetVariableOptions,
    ) -> Result<(), NypaDbControlQueueError> {
        self.send(NypaDbControlOperation::SetVariable {
            stream_id,
            name: name.into(),
            value,
            options,
        })
    }

    pub(crate) fn activate_fault(
        &self,
        entity: Entity,
        stream_id: usize,
        name: &str,
        options: NypaDbSetVariableOptions,
    ) -> Result<u64, NypaDbControlQueueError> {
        self.send_command(
            NypaDbControlOperation::SetVariable {
                stream_id,
                name: name.to_owned(),
                value: 1.0,
                options,
            },
            Some(entity),
        )
    }

    /// Set several variables in one state-vector write.
    ///
    /// All updates must belong to the same state-vector source. The server validates the entire
    /// batch before applying any of it.
    pub fn set_variables<I, U>(
        &self,
        stream_id: usize,
        updates: I,
    ) -> Result<(), NypaDbControlQueueError>
    where
        I: IntoIterator<Item = U>,
        U: Into<NypaDbVariableUpdate>,
    {
        self.send(NypaDbControlOperation::SetVariables {
            stream_id,
            updates: updates.into_iter().map(Into::into).collect(),
        })
    }

    /// Reset one variable to zero.
    ///
    /// This uses the server's single-variable update path so other variables in the stream are
    /// left unchanged.
    pub fn reset_variable(
        &self,
        stream_id: usize,
        name: impl Into<String>,
    ) -> Result<(), NypaDbControlQueueError> {
        self.send(NypaDbControlOperation::ResetVariable {
            stream_id,
            name: name.into(),
        })
    }

    /// Reset every variable in a stream to its configured initial value.
    pub fn reset_variables(&self, stream_id: usize) -> Result<(), NypaDbControlQueueError> {
        self.send(NypaDbControlOperation::ResetVariables { stream_id })
    }

    pub fn return_to_live(&self) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::ReturnToLive)
    }

    pub fn list_regions(&self, limit: usize) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::ListRegions { limit })
    }

    /// Queue a sealed-region lookup. Observe [`NypaDbRegionDetails`] for the result.
    pub fn get_region(&self, id: impl Into<String>) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::GetRegion { id: id.into() })
    }

    /// Queue a capture start. Observe [`NypaDbRegionStarted`] for the assigned ID.
    pub fn start_region(&self, name: impl Into<String>) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::StartRegion { name: name.into() })
    }

    /// Request that the active capture stop. Observe [`NypaDbReplayCompleted`] for acceptance
    /// and [`NypaDbRegionsListed`] to find the sealed recording.
    pub fn end_region(&self) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::EndRegion)
    }

    /// Queue a manual POI for an active or sealed ROI.
    ///
    /// Observe [`NypaDbRegionPoiCreated`] for the saved marker or [`NypaDbRegionPoiError`] on failure.
    pub fn create_region_poi(
        &self,
        region_id: impl Into<String>,
        timestamp_microseconds: u64,
        label: Option<String>,
    ) -> Result<(), NypaDbControlQueueError> {
        self.tx
            .send(ControlRequest::CreateRegionPoi(QueuedRequest::new(
                CreateRegionPoi {
                    region_id: region_id.into(),
                    timestamp_microseconds,
                    label,
                },
            )))
            .map_err(|_| NypaDbControlQueueError)
    }

    /// Permanently delete a sealed, unpreserved region outside the current replay selection.
    pub fn delete_region(&self, id: impl Into<String>) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::DeleteRegion { id: id.into() })
    }

    /// Set whether a sealed region pins its recording session.
    pub fn set_region_preserved(
        &self,
        id: impl Into<String>,
        preserved: bool,
    ) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::SetRegionPreserved {
            id: id.into(),
            preserved,
        })
    }

    pub fn replay_region(&self, id: impl Into<String>) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::ReplayRegion { id: id.into() })
    }

    /// Seek to an absolute simulation timestamp and leave playback paused.
    /// Consecutive pending seeks may be superseded by the latest target.
    pub fn seek_replay_time(
        &self,
        timestamp_microseconds: u64,
    ) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::SeekReplayTime {
            timestamp_microseconds,
        })
    }

    pub fn start_replay_playback(&self) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::StartReplayPlayback)
    }

    pub fn stop_replay_playback(&self) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::StopReplayPlayback)
    }

    pub fn set_replay_speed(&self, rate: f64) -> Result<(), NypaDbControlQueueError> {
        self.request_replay(NypaDbReplayRequest::SetReplaySpeed { rate })
    }

    pub fn request_replay(
        &self,
        request: NypaDbReplayRequest,
    ) -> Result<(), NypaDbControlQueueError> {
        self.tx
            .send(ControlRequest::Replay(QueuedRequest::new(request)))
            .map_err(|_| NypaDbControlQueueError)
    }

    fn send(&self, operation: NypaDbControlOperation) -> Result<(), NypaDbControlQueueError> {
        self.send_command(operation, None).map(|_| ())
    }

    fn send_command(
        &self,
        operation: NypaDbControlOperation,
        fault: Option<Entity>,
    ) -> Result<u64, NypaDbControlQueueError> {
        let request = QueuedRequest::new(operation);
        let id = request.id;
        self.tx
            .send(ControlRequest::Command { request, fault })
            .map_err(|_| NypaDbControlQueueError)?;
        Ok(id)
    }

    fn drain(&self, mut f: impl FnMut(ControlReply)) {
        let rx = self
            .rx
            .lock()
            .expect("NYPA DB control response lock poisoned");

        loop {
            match rx.try_recv() {
                Ok(response) => f(response),
                Err(TryRecvError::Empty) => return,
                Err(TryRecvError::Disconnected) => return,
            }
        }
    }
}

impl Drop for NypaDbControl {
    fn drop(&mut self) {
        let _ = self.tx.send(ControlRequest::Stop);

        if let Some(worker) = self
            .worker
            .lock()
            .expect("NYPA DB control worker lock poisoned")
            .take()
        {
            let _ = worker.join();
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct NypaDbControlQueueError;

impl fmt::Display for NypaDbControlQueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NYPA DB control worker is closed")
    }
}

impl std::error::Error for NypaDbControlQueueError {}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NypaDbSetVariableOptions {
    pub start_region: Option<NypaDbStartRegion>,
}

impl NypaDbSetVariableOptions {
    pub fn start_region(name: impl Into<String>) -> Self {
        Self {
            start_region: Some(NypaDbStartRegion {
                id: None,
                name: Some(name.into()),
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct NypaDbStartRegion {
    pub id: Option<String>,
    pub name: Option<String>,
}

/// One requested change in a [`NypaDbControl::set_variables`] batch.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct NypaDbVariableUpdate {
    pub name: String,
    pub value: f32,
}

impl<N> From<(N, f32)> for NypaDbVariableUpdate
where
    N: Into<String>,
{
    fn from((name, value): (N, f32)) -> Self {
        Self {
            name: name.into(),
            value,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum NypaDbControlOperation {
    GetVariables {
        stream_id: usize,
    },
    SetVariable {
        stream_id: usize,
        name: String,
        value: f32,
        options: NypaDbSetVariableOptions,
    },
    SetVariables {
        stream_id: usize,
        updates: Vec<NypaDbVariableUpdate>,
    },
    ResetVariable {
        stream_id: usize,
        name: String,
    },
    ResetVariables {
        stream_id: usize,
    },
}

impl NypaDbControlOperation {
    pub fn stream_id(&self) -> usize {
        match self {
            Self::GetVariables { stream_id }
            | Self::SetVariable { stream_id, .. }
            | Self::SetVariables { stream_id, .. }
            | Self::ResetVariable { stream_id, .. }
            | Self::ResetVariables { stream_id } => *stream_id,
        }
    }
}

#[derive(Resource, Default, Clone, Debug)]
pub struct NypaDbVariables {
    pub streams: Vec<NypaDbVariableStream>,
}

impl NypaDbVariables {
    pub fn stream(&self, stream_id: usize) -> Option<&NypaDbVariableStream> {
        self.streams
            .iter()
            .find(|stream| stream.stream_id == stream_id)
    }

    pub fn variable(&self, stream_id: usize, internal_name: &str) -> Option<&NypaDbVariable> {
        self.stream(stream_id)?
            .variables
            .iter()
            .find(|variable| variable.internal_name == internal_name)
    }

    fn upsert_stream(&mut self, stream: NypaDbVariableStream) {
        match self
            .streams
            .iter_mut()
            .find(|current| current.stream_id == stream.stream_id)
        {
            Some(current) => *current = stream,
            None => {
                self.streams.push(stream);
                self.streams.sort_by_key(|stream| stream.stream_id);
            }
        }
    }

    fn apply_update(&mut self, update: &NypaDbVariableSet) {
        let Some(variable) = self
            .streams
            .iter_mut()
            .find(|stream| stream.stream_id == update.stream_id)
            .and_then(|stream| {
                stream
                    .variables
                    .iter_mut()
                    .find(|variable| variable.internal_name == update.name)
            })
        else {
            return;
        };

        variable.value = update.value;
    }

    fn apply_batch_update(&mut self, update: &NypaDbVariablesSet) {
        for variable_update in &update.updates {
            self.apply_update(&NypaDbVariableSet {
                stream_id: update.stream_id,
                name: variable_update.name.clone(),
                value: variable_update.value,
            });
        }
    }

    fn apply_reset(&mut self, reset: &NypaDbVariableReset) {
        if reset.skipped {
            return;
        }

        let Some(stream) = self
            .streams
            .iter_mut()
            .find(|stream| stream.stream_id == reset.stream_id)
        else {
            return;
        };

        for variable in &mut stream.variables {
            variable.value = variable.initial_value;
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NypaDbVariableStream {
    pub stream_id: usize,
    pub strategy: NypaDbVariableStrategy,
    pub variables: Vec<NypaDbVariable>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NypaDbVariableStrategy {
    JsonRpc,
    StateVector,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NypaDbVariable {
    pub name: String,
    pub internal_name: String,
    pub description: Option<String>,
    pub initial_value: f32,
    pub value: f32,
    pub min: Option<f32>,
    pub max: Option<f32>,
    pub semantic: NypaDbVariableSemantic,
    pub index: Option<usize>,
    pub source: Option<usize>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NypaDbVariableSemantic {
    Bool,
    Real,
}

#[derive(Clone, Debug, Event)]
pub struct NypaDbVariablesChanged {
    pub stream_id: usize,
}

#[derive(Clone, Debug, Event)]
pub struct NypaDbVariableSet {
    pub stream_id: usize,
    pub name: String,
    pub value: f32,
}

/// Emitted after the server accepts and delivers a batch variable update.
#[derive(Clone, Debug, Event)]
pub struct NypaDbVariablesSet {
    pub stream_id: usize,
    pub strategy: NypaDbVariableStrategy,
    pub sources: Vec<usize>,
    /// Accepted updates with server-coerced values, in request order.
    pub updates: Vec<NypaDbVariableUpdate>,
}

#[derive(Clone, Debug, Event)]
pub struct NypaDbVariableReset {
    pub stream_id: usize,
    pub strategy: NypaDbVariableStrategy,
    pub reset_count: usize,
    pub skipped: bool,
    pub message: String,
}

#[derive(Clone, Debug, Event)]
pub struct NypaDbControlError {
    pub stream_id: usize,
    pub operation: NypaDbControlOperation,
    pub message: String,
}

enum ControlRequest {
    Command {
        request: QueuedRequest<NypaDbControlOperation>,
        fault: Option<Entity>,
    },
    Replay(QueuedRequest<NypaDbReplayRequest>),
    CreateRegionPoi(QueuedRequest<CreateRegionPoi>),
    Stop,
}

#[derive(Serialize)]
struct CreateRegionPoi {
    region_id: String,
    timestamp_microseconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<String>,
}

struct QueuedRequest<T> {
    id: u64,
    queued_at: Instant,
    operation: T,
}

impl<T> QueuedRequest<T> {
    fn new(operation: T) -> Self {
        static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed),
            queued_at: Instant::now(),
            operation,
        }
    }
}

#[derive(Event)]
pub(crate) struct FaultActivationFinished {
    pub entity: Entity,
    pub request_id: u64,
    pub active: bool,
}

enum ControlResponse {
    Variables(NypaDbVariableStream),
    VariableSet(NypaDbVariableSet),
    VariablesSet(NypaDbVariablesSet),
    VariableReset(NypaDbVariableReset),
    Error(NypaDbControlError),
    RegionsListed(NypaDbRegionsListed),
    RegionDetails(NypaDbRegionDetails),
    RegionStarted(NypaDbRegionStarted),
    RegionPoiCreated(NypaDbRegionPoiCreated),
    RegionPoiError(NypaDbRegionPoiError),
    ReplayCompleted(NypaDbReplayCompleted),
    ReplayError(NypaDbReplayError),
}

struct ControlReply {
    response: ControlResponse,
    fault_finished: Option<FaultActivationFinished>,
}

fn queue_replay_request(
    request: On<NypaDbReplayRequest>,
    control: Res<NypaDbControl>,
    mut commands: Commands,
) {
    if let Err(error) = control.request_replay(request.event().clone()) {
        commands.trigger(NypaDbReplayError {
            request: request.event().clone(),
            message: error.to_string(),
        });
    }
}

pub(crate) fn drain_nypa_control(
    control: Res<NypaDbControl>,
    mut variables: ResMut<NypaDbVariables>,
    mut commands: Commands,
) {
    control.drain(|reply| {
        match reply.response {
            ControlResponse::Variables(stream) => {
                let stream_id = stream.stream_id;
                variables.upsert_stream(stream);
                commands.trigger(NypaDbVariablesChanged { stream_id });
            }
            ControlResponse::VariableSet(update) => {
                variables.apply_update(&update);
                commands.trigger(NypaDbVariablesChanged {
                    stream_id: update.stream_id,
                });
                commands.trigger(update);
            }
            ControlResponse::VariablesSet(update) => {
                variables.apply_batch_update(&update);
                commands.trigger(NypaDbVariablesChanged {
                    stream_id: update.stream_id,
                });
                commands.trigger(update);
            }
            ControlResponse::VariableReset(reset) => {
                variables.apply_reset(&reset);
                commands.trigger(NypaDbVariablesChanged {
                    stream_id: reset.stream_id,
                });
                commands.trigger(reset);
            }
            ControlResponse::Error(error) => {
                commands.trigger(error);
            }
            ControlResponse::RegionsListed(regions) => commands.trigger(regions),
            ControlResponse::RegionDetails(region) => commands.trigger(region),
            ControlResponse::RegionStarted(region) => commands.trigger(region),
            ControlResponse::RegionPoiCreated(created) => commands.trigger(created),
            ControlResponse::RegionPoiError(error) => commands.trigger(error),
            ControlResponse::ReplayCompleted(completed) => commands.trigger(completed),
            ControlResponse::ReplayError(error) => commands.trigger(error),
        }
        if let Some(finished) = reply.fault_finished {
            commands.trigger(finished);
        }
    });
}

fn control_worker(
    endpoint: String,
    request_rx: Receiver<ControlRequest>,
    response_tx: Sender<ControlReply>,
    diagnostics: Diagnostics,
) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(DEFAULT_CONTROL_TIMEOUT))
        .build()
        .into();

    let mut next_request = None;
    while let Some(request) = next_request.take().or_else(|| request_rx.recv().ok()) {
        let (response, fault_finished) = match request {
            ControlRequest::Command { request, fault } => {
                let started = Instant::now();
                let operation = request.operation;
                let (method, params) = operation_rpc(&operation);
                let result = send_rpc(&agent, &endpoint, request.id, method, Some(params))
                    .and_then(|result| decode_operation(&operation, result));
                let variable = match &operation {
                    NypaDbControlOperation::SetVariable { name, .. }
                    | NypaDbControlOperation::ResetVariable { name, .. } => Some(name.as_str()),
                    _ => None,
                };
                if !matches!(operation, NypaDbControlOperation::GetVariables { .. })
                    || result.is_err()
                {
                    diagnostics.rpc_finished(
                        request.id,
                        request.queued_at,
                        started,
                        format_args!(
                            "method={method} stream={} variable={variable:?}",
                            operation.stream_id()
                        ),
                        result.as_ref().err().map(String::as_str),
                    );
                }
                let fault_finished = fault.map(|entity| FaultActivationFinished {
                    entity,
                    request_id: request.id,
                    active: matches!(&result, Ok(ControlResponse::VariableSet(update)) if update.value >= 0.5),
                });
                let response = match result {
                    Ok(response) => response,
                    Err(message) => ControlResponse::Error(NypaDbControlError {
                        stream_id: operation.stream_id(),
                        operation,
                        message,
                    }),
                };
                (response, fault_finished)
            }
            ControlRequest::Replay(request) => {
                let (request, deferred) = coalesce_replay_seeks(request, &request_rx);
                next_request = deferred;
                let started = Instant::now();
                let (method, params) = request.operation.rpc();
                let result = send_replay_request(
                    &agent,
                    &endpoint,
                    request.id,
                    &request.operation,
                    method,
                    params,
                );
                diagnostics.rpc_finished(
                    request.id,
                    request.queued_at,
                    started,
                    format_args!("method={method}"),
                    result.as_ref().err().map(String::as_str),
                );
                let response = match result {
                    Ok(response) => response,
                    Err(message) => ControlResponse::ReplayError(NypaDbReplayError {
                        request: request.operation,
                        message,
                    }),
                };
                (response, None)
            }
            ControlRequest::CreateRegionPoi(request) => {
                let started = Instant::now();
                let operation = request.operation;
                let method = "create_region_poi";
                let result = send_rpc(
                    &agent,
                    &endpoint,
                    request.id,
                    method,
                    Some(json!(&operation)),
                )
                .and_then(|value| serde_json::from_value(value).map_err(|error| error.to_string()));
                diagnostics.rpc_finished(
                    request.id,
                    request.queued_at,
                    started,
                    format_args!("method={method} region={}", operation.region_id),
                    result.as_ref().err().map(String::as_str),
                );
                let response = match result {
                    Ok(created) => ControlResponse::RegionPoiCreated(created),
                    Err(message) => ControlResponse::RegionPoiError(NypaDbRegionPoiError {
                        region_id: operation.region_id,
                        timestamp_microseconds: operation.timestamp_microseconds,
                        message,
                    }),
                };
                (response, None)
            }
            ControlRequest::Stop => return,
        };

        if response_tx
            .send(ControlReply {
                response,
                fault_finished,
            })
            .is_err()
        {
            return;
        }
    }
}

fn coalesce_replay_seeks(
    mut request: QueuedRequest<NypaDbReplayRequest>,
    request_rx: &Receiver<ControlRequest>,
) -> (QueuedRequest<NypaDbReplayRequest>, Option<ControlRequest>) {
    if matches!(
        request.operation,
        NypaDbReplayRequest::SeekReplayTime { .. }
    ) {
        while let Ok(next) = request_rx.try_recv() {
            match next {
                ControlRequest::Replay(
                    seek @ QueuedRequest {
                        operation: NypaDbReplayRequest::SeekReplayTime { .. },
                        ..
                    },
                ) => {
                    request = seek;
                }
                other => return (request, Some(other)),
            }
        }
    }
    (request, None)
}

fn send_replay_request(
    agent: &ureq::Agent,
    endpoint: &str,
    id: u64,
    request: &NypaDbReplayRequest,
    method: &'static str,
    params: Option<Value>,
) -> Result<ControlResponse, String> {
    if let NypaDbReplayRequest::SetReplaySpeed { rate } = request
        && !rate.is_finite()
    {
        return Err("replay rate must be finite".to_string());
    }

    let result = send_rpc(agent, endpoint, id, method, params)?;
    decode_replay_response(request, result)
}

fn decode_replay_response(
    request: &NypaDbReplayRequest,
    result: Value,
) -> Result<ControlResponse, String> {
    match request {
        NypaDbReplayRequest::ListRegions { .. } => serde_json::from_value(result)
            .map(ControlResponse::RegionsListed)
            .map_err(|err| err.to_string()),
        NypaDbReplayRequest::GetRegion { .. } => serde_json::from_value(result)
            .map(ControlResponse::RegionDetails)
            .map_err(|err| err.to_string()),
        NypaDbReplayRequest::StartRegion { .. } => serde_json::from_value(result)
            .map(ControlResponse::RegionStarted)
            .map_err(|err| err.to_string()),
        _ => Ok(ControlResponse::ReplayCompleted(NypaDbReplayCompleted {
            request: request.clone(),
        })),
    }
}

fn decode_operation(
    operation: &NypaDbControlOperation,
    result: Value,
) -> Result<ControlResponse, String> {
    match operation {
        NypaDbControlOperation::GetVariables { .. } => {
            let stream = serde_json::from_value::<NypaDbVariableStream>(result)
                .map_err(|err| err.to_string())?;
            Ok(ControlResponse::Variables(stream))
        }
        NypaDbControlOperation::SetVariable { .. }
        | NypaDbControlOperation::ResetVariable { .. } => {
            let update = serde_json::from_value::<VariableUpdateResult>(result)
                .map_err(|err| err.to_string())?;
            Ok(ControlResponse::VariableSet(NypaDbVariableSet {
                stream_id: update.stream_id,
                name: update.name,
                value: update.value,
            }))
        }
        NypaDbControlOperation::SetVariables { .. } => {
            let update = serde_json::from_value::<VariableBatchUpdateResult>(result)
                .map_err(|err| err.to_string())?;
            Ok(ControlResponse::VariablesSet(NypaDbVariablesSet {
                stream_id: update.stream_id,
                strategy: update.strategy,
                sources: update.sources,
                updates: update.updates,
            }))
        }
        NypaDbControlOperation::ResetVariables { .. } => {
            let reset = serde_json::from_value::<VariableResetResult>(result)
                .map_err(|err| err.to_string())?;
            Ok(ControlResponse::VariableReset(NypaDbVariableReset {
                stream_id: reset.stream_id,
                strategy: reset.strategy,
                reset_count: reset.reset_count,
                skipped: reset.skipped,
                message: reset.message,
            }))
        }
    }
}

fn send_rpc(
    agent: &ureq::Agent,
    endpoint: &str,
    id: u64,
    method: &'static str,
    params: Option<Value>,
) -> Result<Value, String> {
    let request = JsonRpcRequest {
        jsonrpc: "2.0",
        id,
        method,
        params,
    };

    agent
        .post(endpoint)
        .send_json(request)
        .map_err(|err| err.to_string())?
        .body_mut()
        .read_json::<JsonRpcResponse>()
        .map_err(|err| err.to_string())?
        .into_result()
}

fn operation_rpc(operation: &NypaDbControlOperation) -> (&'static str, Value) {
    match operation {
        NypaDbControlOperation::GetVariables { stream_id } => {
            ("get_variables", json!({ "stream_id": stream_id }))
        }
        NypaDbControlOperation::SetVariable {
            stream_id,
            name,
            value,
            options,
        } => {
            let mut params = serde_json::Map::from_iter([
                ("stream_id".to_string(), json!(stream_id)),
                ("name".to_string(), json!(name)),
                ("value".to_string(), json!(value)),
            ]);

            if let Some(start_region) = &options.start_region {
                params.insert("start_region".to_string(), start_region.to_json());
            }

            ("set_variable", Value::Object(params))
        }
        NypaDbControlOperation::SetVariables { stream_id, updates } => (
            "set_variables",
            json!({
                "stream_id": stream_id,
                "updates": updates,
            }),
        ),
        NypaDbControlOperation::ResetVariable { stream_id, name } => (
            "set_variable",
            json!({
                "stream_id": stream_id,
                "name": name,
                "value": 0.0,
                "reset": true,
            }),
        ),
        NypaDbControlOperation::ResetVariables { stream_id } => {
            ("reset_variables", json!({ "stream_id": stream_id }))
        }
    }
}

impl NypaDbStartRegion {
    fn to_json(&self) -> Value {
        let mut value = serde_json::Map::new();

        if let Some(id) = &self.id {
            value.insert("id".to_string(), json!(id));
        }
        if let Some(name) = &self.name {
            value.insert("name".to_string(), json!(name));
        }

        Value::Object(value)
    }
}

#[derive(Serialize)]
struct JsonRpcRequest {
    jsonrpc: &'static str,
    id: u64,
    method: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    params: Option<Value>,
}

#[derive(Deserialize)]
struct JsonRpcResponse {
    #[serde(default, deserialize_with = "deserialize_present_result")]
    result: Option<Value>,
    error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    fn into_result(self) -> Result<Value, String> {
        if let Some(error) = self.error {
            return Err(error.to_string());
        }
        self.result
            .ok_or_else(|| "JSON-RPC response did not include a result".to_string())
    }
}

fn deserialize_present_result<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct JsonRpcError {
    code: i64,
    message: String,
    data: Option<Value>,
}

impl fmt::Display for JsonRpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.data {
            Some(data) => write!(f, "JSON-RPC error {}: {} ({data})", self.code, self.message),
            None => write!(f, "JSON-RPC error {}: {}", self.code, self.message),
        }
    }
}

#[derive(Deserialize)]
struct VariableUpdateResult {
    stream_id: usize,
    name: String,
    value: f32,
}

#[derive(Deserialize)]
struct VariableBatchUpdateResult {
    stream_id: usize,
    strategy: NypaDbVariableStrategy,
    sources: Vec<usize>,
    updates: Vec<NypaDbVariableUpdate>,
}

#[derive(Deserialize)]
struct VariableResetResult {
    stream_id: usize,
    strategy: NypaDbVariableStrategy,
    reset_count: usize,
    skipped: bool,
    message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fault_can_be_triggered_again_after_an_acknowledgment_and_newer_clear_snapshot() {
        use crate::{
            FaultArea, FaultRequested, FaultSpawnSource, Faulted, NypaDbFaultPlugin,
            NypaDbFaultTrigger,
        };

        let (tx, requests) = mpsc::channel();
        let (replies, rx) = mpsc::channel();
        let mut app = App::new();
        app.add_plugins((MinimalPlugins, AssetPlugin::default(), NypaDbFaultPlugin))
            .init_resource::<Assets<StandardMaterial>>()
            .insert_resource(NypaDbControl {
                tx,
                rx: Mutex::new(rx),
                worker: Mutex::new(None),
            })
            .insert_resource(NypaDbVariables {
                streams: vec![test_stream(0, 0.0)],
            })
            .add_systems(Update, drain_nypa_control);
        app.world_mut()
            .spawn((FaultSpawnSource, GlobalTransform::default()));
        let mut area = FaultArea::variable(0, "gain");
        area.throw_speed = Some(0.0);
        let fault = app
            .world_mut()
            .spawn((area, GlobalTransform::default()))
            .id();

        app.world_mut()
            .trigger(NypaDbFaultTrigger { target: fault });
        app.world_mut().flush();
        let ControlRequest::Command {
            request,
            fault: Some(target),
        } = requests.try_recv().unwrap()
        else {
            panic!("expected a tracked activation");
        };
        assert_eq!(target, fault);
        assert!(app.world().entity(fault).contains::<FaultRequested>());

        // The app hasn't run Update since the activation and the later clear by another controller.
        replies
            .send(ControlReply {
                response: ControlResponse::VariableSet(NypaDbVariableSet {
                    stream_id: 0,
                    name: "gain".into(),
                    value: 1.0,
                }),
                fault_finished: Some(FaultActivationFinished {
                    entity: fault,
                    request_id: request.id,
                    active: true,
                }),
            })
            .unwrap();
        replies
            .send(ControlReply {
                response: ControlResponse::Variables(test_stream(0, 0.0)),
                fault_finished: None,
            })
            .unwrap();
        app.update();

        assert!(!app.world().entity(fault).contains::<Faulted>());
        assert!(!app.world().entity(fault).contains::<FaultRequested>());
        app.world_mut()
            .trigger(NypaDbFaultTrigger { target: fault });
        app.world_mut().flush();
        assert!(matches!(
            requests.try_recv().unwrap(),
            ControlRequest::Command { request: retry, fault: Some(target) }
                if target == fault && retry.id != request.id
        ));
    }

    #[test]
    fn replay_events_queue_requests_and_coalesce_seeks_in_order() {
        let (tx, requests) = mpsc::channel();
        let (_, rx) = mpsc::channel();
        let mut app = App::new();
        app.insert_resource(NypaDbControl {
            tx,
            rx: Mutex::new(rx),
            worker: Mutex::new(None),
        })
        .add_observer(queue_replay_request);

        let seek = |timestamp_microseconds| NypaDbReplayRequest::SeekReplayTime {
            timestamp_microseconds,
        };
        let play = NypaDbReplayRequest::StartReplayPlayback;
        let live = NypaDbReplayRequest::ReturnToLive;
        for request in [
            seek(10),
            seek(20),
            play.clone(),
            seek(30),
            seek(40),
            live.clone(),
        ] {
            app.world_mut().trigger(request);
        }

        let ControlRequest::Replay(first) = requests.try_recv().unwrap() else {
            panic!("expected a replay request from the observer");
        };
        let (latest, next) = coalesce_replay_seeks(first, &requests);
        assert_eq!(latest.operation, seek(20));
        assert!(matches!(next, Some(ControlRequest::Replay(request)) if request.operation == play));

        let ControlRequest::Replay(first) = requests.try_recv().unwrap() else {
            panic!("expected a replay request after Play");
        };
        let (latest, next) = coalesce_replay_seeks(first, &requests);
        assert_eq!(latest.operation, seek(40));
        assert!(matches!(next, Some(ControlRequest::Replay(request)) if request.operation == live));
        assert!(matches!(requests.try_recv(), Err(TryRecvError::Empty)));
    }

    #[test]
    fn create_region_poi_request_and_response_match_server_rpc_shape() {
        let request = CreateRegionPoi {
            region_id: "region".into(),
            timestamp_microseconds: 123,
            label: None,
        };
        assert_eq!(
            json!(request),
            json!({ "region_id": "region", "timestamp_microseconds": 123 })
        );
        let result: NypaDbRegionPoiCreated = serde_json::from_value(json!({
            "region_id": "region",
            "poi": {
                "id": "point", "timestamp_microseconds": 123, "label": "Point of interest",
                "kind": "manual", "objects": [], "metadata": {}
            }
        }))
        .unwrap();
        assert_eq!(result.region_id, "region");
        assert_eq!(result.poi.id, "point");
        assert_eq!(result.poi.label, "Point of interest");
        assert_eq!(result.poi.kind, NypaDbRegionPoiKind::Manual);
    }

    #[test]
    fn replay_requests_match_server_rpc_shape() {
        use NypaDbReplayRequest::*;

        for (request, method, params) in [
            (ReturnToLive, "return_to_live", None),
            (
                ListRegions { limit: 5 },
                "list_regions",
                Some(json!({ "limit": 5 })),
            ),
            (
                GetRegion {
                    id: "region".into(),
                },
                "get_region",
                Some(json!({ "id": "region" })),
            ),
            (
                StartRegion {
                    name: "Event 1".into(),
                },
                "start_region",
                Some(json!({ "name": "Event 1" })),
            ),
            (EndRegion, "end_region", None),
            (
                DeleteRegion {
                    id: "region".into(),
                },
                "delete_region",
                Some(json!({ "id": "region" })),
            ),
            (
                SetRegionPreserved {
                    id: "region".into(),
                    preserved: true,
                },
                "set_region_preserved",
                Some(json!({ "id": "region", "preserved": true })),
            ),
            (
                SetRegionPreserved {
                    id: "region".into(),
                    preserved: false,
                },
                "set_region_preserved",
                Some(json!({ "id": "region", "preserved": false })),
            ),
            (
                ReplayRegion {
                    id: "region".into(),
                },
                "replay_region",
                Some(json!({ "id": "region" })),
            ),
            (
                SeekReplayTime {
                    timestamp_microseconds: 123,
                },
                "seek_replay_time",
                Some(json!({ "timestamp_microseconds": 123 })),
            ),
            (StartReplayPlayback, "start_replay_playback", None),
            (StopReplayPlayback, "stop_replay_playback", None),
            (
                SetReplaySpeed { rate: -0.5 },
                "set_replay_speed",
                Some(json!({ "rate": -0.5 })),
            ),
        ] {
            let (rpc_method, rpc_params) = request.rpc();
            let wire = serde_json::to_value(JsonRpcRequest {
                jsonrpc: "2.0",
                id: 1,
                method: rpc_method,
                params: rpc_params,
            })
            .unwrap();

            assert_eq!(wire["method"], method);
            assert_eq!(wire.get("params"), params.as_ref());
        }
    }

    #[test]
    fn rpc_distinguishes_null_acknowledgment_from_missing_result_and_error() {
        let result = |wire| {
            serde_json::from_value::<JsonRpcResponse>(wire)
                .unwrap()
                .into_result()
        };

        assert_eq!(result(json!({ "result": null })), Ok(Value::Null));
        assert!(result(json!({})).is_err());
        assert_eq!(
            result(json!({ "error": { "code": -32600, "message": "bad rate" } })),
            Err("JSON-RPC error -32600: bad rate".into()),
        );
    }

    #[test]
    fn decodes_region_details_and_capture_replies() {
        use NypaDbReplayRequest::*;

        let details = decode_replay_response(
            &GetRegion { id: "region".into() },
            json!({
                "id": "region",
                "name": "Event 1",
                "preserved": false,
                "start_time_microseconds": 100,
                "end_time_microseconds": 200,
                "stream_ids": [0],
                "bytes_written": 32,
                "pretrigger_bytes": 0,
                "stop_reasons": ["user"],
                "points_of_interest": [
                    { "id": "manual", "label": "Marker", "kind": "manual", "timestamp_microseconds": 150 },
                    { "id": "trigger", "label": "Trigger", "kind": "variable_trigger", "timestamp_microseconds": null }
                ]
            }),
        ).unwrap();
        let ControlResponse::RegionDetails(details) = details else {
            panic!("expected sealed region details");
        };
        assert_eq!(details.recording.id, "region");
        let [manual, trigger] = details.points_of_interest.as_slice() else {
            panic!("expected both points of interest");
        };
        assert_eq!(manual.id, "manual");
        assert_eq!(manual.label, "Marker");
        assert_eq!(manual.kind, NypaDbRegionPoiKind::Manual);
        assert_eq!(manual.timestamp_microseconds, Some(150));
        assert_eq!(trigger.kind, NypaDbRegionPoiKind::VariableTrigger);
        assert_eq!(trigger.timestamp_microseconds, None);

        let start = StartRegion {
            name: "Event 1".into(),
        };
        assert!(matches!(
            decode_replay_response(&start, json!({ "id": "new-region" })).unwrap(),
            ControlResponse::RegionStarted(region) if region.id == "new-region"
        ));
        assert!(matches!(
            decode_replay_response(&EndRegion, Value::Null).unwrap(),
            ControlResponse::ReplayCompleted(NypaDbReplayCompleted { request: EndRegion })
        ));
    }

    #[test]
    fn parses_sealed_and_active_region_status() {
        let listed: NypaDbRegionsListed = serde_json::from_value(json!({
            "regions": [{
                "id": "sealed",
                "name": null,
                "preserved": true,
                "start_time_microseconds": 123,
                "end_time_microseconds": null,
                "stream_ids": [0, 3],
                "bytes_written": 0,
                "pretrigger_bytes": 0,
                "stop_reasons": ["max_time"]
            }],
            "active": {
                "id": "active",
                "name": "Current recording",
                "state": "recording",
                "started_source_count": 2,
                "total_source_count": 2,
                "start_time_microseconds": 456,
                "max_duration_microseconds": null
            },
            "active_warning": "Still recording"
        }))
        .unwrap();

        assert!(listed.regions[0].preserved);
        assert_eq!(listed.regions[0].start_time_microseconds, 123);
        assert_eq!(listed.regions[0].end_time_microseconds, None);
        assert_eq!(
            listed.regions[0].stop_reasons,
            [NypaDbRegionStopReason::MaxTime]
        );
        assert_eq!(
            listed.active.unwrap().state,
            NypaDbRegionRecordingPhase::Recording
        );
        assert_eq!(listed.active_warning.as_deref(), Some("Still recording"));
    }

    #[test]
    fn variables_upsert_keeps_streams_sorted() {
        let mut variables = NypaDbVariables::default();

        variables.upsert_stream(test_stream(2, 1.0));
        variables.upsert_stream(test_stream(0, 2.0));
        variables.upsert_stream(test_stream(2, 3.0));

        assert_eq!(variables.streams.len(), 2);
        assert_eq!(variables.streams[0].stream_id, 0);
        assert_eq!(variables.streams[1].stream_id, 2);
        assert_eq!(variables.streams[1].variables[0].value, 3.0);
    }

    #[test]
    fn variable_update_changes_reflected_value() {
        let mut variables = NypaDbVariables::default();
        variables.upsert_stream(test_stream(0, 1.0));

        variables.apply_update(&NypaDbVariableSet {
            stream_id: 0,
            name: "gain".to_string(),
            value: 2.5,
        });

        assert_eq!(variables.variable(0, "gain").unwrap().value, 2.5);
    }

    #[test]
    fn variable_batch_update_changes_all_reflected_values() {
        let mut variables = NypaDbVariables::default();
        let mut stream = test_stream(0, 1.0);
        stream.variables.push(NypaDbVariable {
            name: "Enabled".to_string(),
            internal_name: "enabled".to_string(),
            description: None,
            initial_value: 0.0,
            value: 0.0,
            min: Some(0.0),
            max: Some(1.0),
            semantic: NypaDbVariableSemantic::Bool,
            index: Some(1),
            source: Some(0),
        });
        variables.upsert_stream(stream);

        variables.apply_batch_update(&NypaDbVariablesSet {
            stream_id: 0,
            strategy: NypaDbVariableStrategy::StateVector,
            sources: vec![0],
            updates: vec![("gain", 2.5).into(), ("enabled", 1.0).into()],
        });

        assert_eq!(variables.variable(0, "gain").unwrap().value, 2.5);
        assert_eq!(variables.variable(0, "enabled").unwrap().value, 1.0);
    }

    #[test]
    fn state_vector_reset_restores_initial_reflected_values() {
        let mut variables = NypaDbVariables::default();
        variables.upsert_stream(test_stream(0, 2.5));

        variables.apply_reset(&NypaDbVariableReset {
            stream_id: 0,
            strategy: NypaDbVariableStrategy::StateVector,
            reset_count: 1,
            skipped: false,
            message: "reset 1 state_vector variable(s)".to_string(),
        });

        assert_eq!(variables.variable(0, "gain").unwrap().value, 1.0);
    }

    #[test]
    fn parses_variable_snapshot_result() {
        let result = json!({
            "stream_id": 0,
            "strategy": "state_vector",
            "variables": [{
                "name": "Breaker",
                "internal_name": "breaker",
                "description": "main breaker",
                "initial_value": 0.0,
                "value": 1.0,
                "min": 0.0,
                "max": 1.0,
                "semantic": "bool",
                "index": 3,
                "source": 1
            }]
        });

        let stream: NypaDbVariableStream = serde_json::from_value(result).unwrap();

        assert_eq!(stream.strategy, NypaDbVariableStrategy::StateVector);
        assert_eq!(stream.variables[0].semantic, NypaDbVariableSemantic::Bool);
        assert_eq!(stream.variables[0].source, Some(1));
    }

    #[test]
    fn set_variable_options_include_start_region_when_present() {
        let (_, params) = operation_rpc(&NypaDbControlOperation::SetVariable {
            stream_id: 0,
            name: "example_gain".to_string(),
            value: 2.5,
            options: NypaDbSetVariableOptions::start_region("gain step"),
        });

        assert_eq!(
            params,
            json!({
                "stream_id": 0,
                "name": "example_gain",
                "value": 2.5,
                "start_region": {
                    "name": "gain step",
                },
            })
        );
    }

    #[test]
    fn set_variables_uses_batch_rpc_shape() {
        let (method, params) = operation_rpc(&NypaDbControlOperation::SetVariables {
            stream_id: 0,
            updates: vec![
                ("state_breaker", 1.0).into(),
                ("state_setpoint", 0.75).into(),
            ],
        });

        assert_eq!(method, "set_variables");
        assert_eq!(
            params,
            json!({
                "stream_id": 0,
                "updates": [
                    { "name": "state_breaker", "value": 1.0 },
                    { "name": "state_setpoint", "value": 0.75 },
                ],
            })
        );
    }

    #[test]
    fn reset_variable_marks_targeted_zero_value_as_reset() {
        let (method, params) = operation_rpc(&NypaDbControlOperation::ResetVariable {
            stream_id: 2,
            name: "breaker_fault".to_string(),
        });

        assert_eq!(method, "set_variable");
        assert_eq!(
            params,
            json!({
                "stream_id": 2,
                "name": "breaker_fault",
                "value": 0.0,
                "reset": true,
            })
        );
    }

    #[test]
    fn parses_variable_batch_result() {
        let result = json!({
            "stream_id": 0,
            "strategy": "state_vector",
            "sources": [1],
            "updates": [
                { "name": "state_breaker", "value": 1.0 },
                { "name": "state_setpoint", "value": 0.75 }
            ]
        });

        let update: VariableBatchUpdateResult = serde_json::from_value(result).unwrap();

        assert_eq!(update.stream_id, 0);
        assert_eq!(update.strategy, NypaDbVariableStrategy::StateVector);
        assert_eq!(update.sources, vec![1]);
        assert_eq!(
            update.updates,
            vec![
                NypaDbVariableUpdate::from(("state_breaker", 1.0)),
                NypaDbVariableUpdate::from(("state_setpoint", 0.75)),
            ]
        );
    }

    fn test_stream(stream_id: usize, value: f32) -> NypaDbVariableStream {
        NypaDbVariableStream {
            stream_id,
            strategy: NypaDbVariableStrategy::JsonRpc,
            variables: vec![NypaDbVariable {
                name: "Gain".to_string(),
                internal_name: "gain".to_string(),
                description: None,
                initial_value: 1.0,
                value,
                min: Some(0.0),
                max: Some(10.0),
                semantic: NypaDbVariableSemantic::Real,
                index: None,
                source: None,
            }],
        }
    }
}
