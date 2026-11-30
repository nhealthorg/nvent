//! Harness Agent Integration for nworkflow
//!
//! Provides orchestrator helpers and handlers for spawning/sending agent tasks via `harness`,
//! correlating harness events, bridging events to the `nworkflow` stream under `agents.*`,
//! and waking the tick when an agent task completes.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

use crate::error::WorkflowError;
use crate::functions::{node_completed, stream_publish, Deps};
use crate::state;
use crate::types::{
    AgentInvocationSpec, AgentResponseSpec, AgentRuntimeOptions, AgentTaskRecord, AgentTaskStatus,
};

pub const AGENT_START_ID: &str = "nworkflow::agent-start";
pub const AGENT_SEND_ID: &str = "nworkflow::agent-send";
pub const AGENT_STATUS_ID: &str = "nworkflow::agent-status";
pub const AGENT_CANCEL_ID: &str = "nworkflow::agent-cancel";
pub const AGENT_EVENT_ID: &str = "nworkflow::agent-event";
pub const AGENT_MESSAGE_UPDATED_ID: &str = "nworkflow::agent-message-updated";
pub const AGENT_MESSAGE_ADDED_ID: &str = "nworkflow::agent-message-added";

pub(crate) fn message_updated_trigger_config() -> Value {
    json!({ "roles": ["assistant"] })
}

pub(crate) fn message_added_trigger_config() -> Value {
    json!({ "roles": ["assistant", "function_result"] })
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentStartRequest {
    pub run_id: String,
    pub node_uid: String,
    pub spec: AgentInvocationSpec,
    #[serde(default)]
    pub options: Option<AgentRuntimeOptions>,
}

#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct AgentStartResponse {
    pub task_id: String,
    pub agent_session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub status: AgentTaskStatus,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentSendRequest {
    pub run_id: String,
    pub task_id: String,
    pub message: String,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentStatusRequest {
    pub run_id: String,
    pub task_id: String,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentCancelRequest {
    pub run_id: String,
    pub task_id: String,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentEventPayload {
    pub session_id: String,
    #[serde(default)]
    pub turn_id: Option<String>,
    #[serde(default)]
    pub event_type: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub result: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentMessageUpdatedPayload {
    pub session_id: String,
    pub entry_id: String,
    pub message: Value,
    pub revision: u64,
    #[serde(default)]
    pub origin: Option<Value>,
    #[serde(default)]
    pub timestamp: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AgentMessageAddedPayload {
    pub session_id: String,
    pub entry_id: String,
    #[serde(default)]
    pub parent_id: Option<String>,
    pub message: Value,
    #[serde(default)]
    pub origin: Option<Value>,
    #[serde(default)]
    pub timestamp: Option<i64>,
}

fn spawn_payload(
    agent_profile: Option<&str>,
    model: Option<&str>,
    provider: Option<&str>,
    folder: Option<&str>,
    task: &str,
    options: Value,
    parent_session_id: Option<&str>,
) -> Value {
    let mut payload = json!({
        "task": task,
        "options": options,
    });

    if let (Some(parent_session_id), Some(payload_obj)) =
        (parent_session_id, payload.as_object_mut())
    {
        payload_obj.insert("parent_session_id".to_string(), json!(parent_session_id));
    }

    if let (Some(agent_profile), Some(payload_obj)) = (agent_profile, payload.as_object_mut()) {
        if let Some(options_obj) = payload_obj
            .get_mut("options")
            .and_then(Value::as_object_mut)
        {
            options_obj.remove("system_prompt");
            options_obj.remove("system_prompt_strategy");
        }
        payload_obj.insert("agent".to_string(), json!(agent_profile));
    }

    if let (Some(model), Some(payload_obj)) = (model, payload.as_object_mut()) {
        payload_obj.insert("model".to_string(), json!(model));
    }
    if let (Some(provider), Some(payload_obj)) = (provider, payload.as_object_mut()) {
        payload_obj.insert("provider".to_string(), json!(provider));
    }
    if let (Some(folder), Some(payload_obj)) = (folder, payload.as_object_mut()) {
        payload_obj.insert("filesystem_root".to_string(), json!(folder));
    }

    payload
}

fn send_payload(
    session_id: &str,
    message: &str,
    model: Option<&str>,
    provider: Option<&str>,
    options: Value,
) -> Value {
    let mut payload = json!({
        "session_id": session_id,
        "message": message,
        "options": options,
    });
    if let (Some(model), Some(payload_obj)) = (model, payload.as_object_mut()) {
        payload_obj.insert("model".to_string(), json!(model));
    }
    if let (Some(provider), Some(payload_obj)) = (provider, payload.as_object_mut()) {
        payload_obj.insert("provider".to_string(), json!(provider));
    }
    payload
}

fn attach_images(
    payload: &mut Value,
    field: &str,
    images: &[crate::types::AgentImageInput],
) -> Result<(), WorkflowError> {
    if images.is_empty() {
        return Ok(());
    }
    if images.len() > 8 || images.iter().map(|image| image.data.len()).sum::<usize>() > 12 * 1024 * 1024 {
        return Err(WorkflowError::State("AGENT_IMAGE_LIMIT_EXCEEDED".to_string()));
    }
    let text = payload[field].as_str().ok_or_else(|| {
        WorkflowError::State("AGENT_IMAGE_MESSAGE_INVALID".to_string())
    })?;
    let mut content = vec![json!({ "type": "text", "text": text })];
    for image in images {
        if !matches!(image.mime.as_str(), "image/jpeg" | "image/png")
            || image.data.is_empty()
            || image.data.len() % 4 != 0
            || !image.data.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'='))
        {
            return Err(WorkflowError::State("AGENT_IMAGE_INVALID: expected JPEG/PNG base64 bytes".to_string()));
        }
        content.push(json!({ "type": "image", "mime": image.mime, "data": image.data }));
    }
    payload[field] = json!({
        "role": "user",
        "content": content,
        "timestamp": crate::ids::now_ms(),
    });
    Ok(())
}

fn spawn_ids(response: &Value) -> Result<(String, Option<String>), WorkflowError> {
    let session_id = response
        .get("child_session_id")
        .or_else(|| response.get("session_id"))
        .or_else(|| response.get("id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            WorkflowError::Trigger(
                "harness::spawn returned success without child_session_id".to_string(),
            )
        })?;
    let turn_id = response
        .get("child_turn_id")
        .or_else(|| response.get("turn_id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);

    Ok((session_id, turn_id))
}

fn send_ids(
    response: &Value,
    expected_session_id: &str,
) -> Result<(String, Option<String>), WorkflowError> {
    let session_id = response
        .get("session_id")
        .or_else(|| response.get("child_session_id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .unwrap_or(expected_session_id)
        .to_owned();
    if session_id != expected_session_id {
        return Err(WorkflowError::Trigger(format!(
            "harness::send changed session from {expected_session_id} to {session_id}"
        )));
    }
    let turn_id = response
        .get("turn_id")
        .or_else(|| response.get("child_turn_id"))
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_owned);

    if turn_id.is_none() {
        return Err(WorkflowError::Trigger(
            "harness::send returned success without turn_id".to_string(),
        ));
    }

    Ok((session_id, turn_id))
}

fn task_node_uid(task: &AgentTaskRecord) -> &str {
    if task.node_uid.is_empty() {
        &task.task_id
    } else {
        &task.node_uid
    }
}

fn harness_stream_options(run_id: &str) -> Value {
    json!({ "stream": { "session_id": run_id, "name": "nworkflow" } })
}

fn agent_node_is_terminal(status: &AgentTaskStatus) -> bool {
    matches!(
        status,
        AgentTaskStatus::Completed | AgentTaskStatus::Failed | AgentTaskStatus::Cancelled
    )
}

fn message_stream_enabled(task: &AgentTaskRecord) -> bool {
    task.message_stream_enabled.unwrap_or(true)
}

fn event_is_stale(
    expected_turn_id: Option<&str>,
    event_turn_id: Option<&str>,
    status_refreshed: bool,
) -> bool {
    !status_refreshed
        && matches!(
            (expected_turn_id, event_turn_id),
            (Some(expected), Some(actual)) if expected != actual
        )
}

fn parse_json_output(value: Value) -> Result<Value, String> {
    match value {
        Value::String(text) => {
            let trimmed = text.trim();
            let content = trimmed
                .strip_prefix("```json")
                .and_then(|value| value.strip_suffix("```"))
                .or_else(|| {
                    trimmed
                        .strip_prefix("```")
                        .and_then(|value| value.strip_suffix("```"))
                })
                .map(str::trim)
                .unwrap_or(trimmed);
            serde_json::from_str(content)
                .map_err(|error| format!("LLM_OUTPUT_INVALID: invalid JSON: {error}"))
        }
        value if value.is_object() || value.is_array() => Ok(value),
        _ => Err("LLM_OUTPUT_INVALID: expected a JSON object, array, or JSON string".to_string()),
    }
}

fn schema_type_matches(value: &Value, expected: &str) -> bool {
    match expected {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "number" => value.is_number(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => true,
    }
}

fn validate_json_schema(value: &Value, schema: &Value, path: &str) -> Result<(), String> {
    let Some(schema) = schema.as_object() else {
        return Ok(());
    };
    if let Some(expected) = schema.get("type") {
        let matches = match expected {
            Value::String(kind) => schema_type_matches(value, kind),
            Value::Array(kinds) => kinds.iter().any(|kind| {
                kind.as_str()
                    .is_some_and(|kind| schema_type_matches(value, kind))
            }),
            _ => true,
        };
        if !matches {
            return Err(format!("LLM_OUTPUT_INVALID: {path} must be {expected}"));
        }
    }
    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        let Some(object) = value.as_object() else {
            return Ok(());
        };
        for field in required.iter().filter_map(Value::as_str) {
            if !object.contains_key(field) {
                return Err(format!("LLM_OUTPUT_INVALID: {path}.{field} is required"));
            }
        }
    }
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        if let Some(object) = value.as_object() {
            for (field, field_schema) in properties {
                if let Some(field_value) = object.get(field) {
                    validate_json_schema(field_value, field_schema, &format!("{path}.{field}"))?;
                }
            }
        }
    }
    if let Some(items) = schema.get("items") {
        if let Some(array) = value.as_array() {
            for (index, item) in array.iter().enumerate() {
                validate_json_schema(item, items, &format!("{path}[{index}]"))?;
            }
        }
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        if !values.iter().any(|candidate| candidate == value) {
            return Err(format!(
                "LLM_OUTPUT_INVALID: {path} is not an allowed value"
            ));
        }
    }
    Ok(())
}

fn normalize_agent_result(
    value: Option<Value>,
    response: Option<&AgentResponseSpec>,
) -> Result<Option<Value>, String> {
    let Some(value) = value else { return Ok(None) };
    let Some(response) = response else {
        return Ok(Some(value));
    };
    if response.format.as_deref().unwrap_or("text") != "json" {
        return Ok(Some(value));
    }
    match parse_json_output(value.clone()) {
        Ok(parsed) => {
            if let Some(schema) = response.schema.as_ref() {
                validate_json_schema(&parsed, schema, "$")?;
            }
            Ok(Some(parsed))
        }
        Err(_error) if response.on_invalid.as_deref() == Some("raw") => Ok(Some(value)),
        Err(error) => Err(error),
    }
}

fn response_prompt(response: Option<&AgentResponseSpec>) -> Option<String> {
    let response = response?;
    if response.format.as_deref().unwrap_or("text") != "json" {
        return None;
    }

    let schema = response
        .schema
        .as_ref()
        .map(|schema| serde_json::to_string_pretty(schema).unwrap_or_else(|_| schema.to_string()));
    Some(match schema {
        Some(schema) => format!(
            "Response requirements:\nReturn only valid JSON matching this schema:\n```json\n{schema}\n```"
        ),
        None => "Response requirements:\nReturn only a valid JSON object or array. Do not wrap it in markdown.".to_string(),
    })
}

fn validation_feedback(error: &str, response: &AgentResponseSpec) -> String {
    let schema = response
        .schema
        .as_ref()
        .map(|schema| serde_json::to_string_pretty(schema).unwrap_or_else(|_| schema.to_string()))
        .unwrap_or_else(|| "(no schema provided)".to_string());
    format!(
        "Your previous response was invalid.\nValidation error: {error}\n\nReturn only corrected JSON matching this schema:\n```json\n{schema}\n```"
    )
}

fn validate_folder(folder: Option<&str>, has_existing_session: bool) -> Result<(), WorkflowError> {
    let Some(folder) = folder else {
        return Ok(());
    };
    if !Path::new(folder).is_absolute() {
        return Err(WorkflowError::InvalidDef(
            "agent folder must be an absolute path visible to the harness worker".to_string(),
        ));
    }
    if has_existing_session {
        return Err(WorkflowError::InvalidDef(
            "agent folder can only be set on the first agent step of a workflow run".to_string(),
        ));
    }
    Ok(())
}

fn harness_parent_session_id(caller_session_id: Option<&str>) -> Option<&str> {
    caller_session_id.filter(|session_id| !session_id.starts_with("wf_"))
}

fn harness_identity(
    spec: &AgentInvocationSpec,
) -> (Option<String>, Option<String>, Option<String>) {
    match &spec.agent {
        Some(crate::types::AgentProfileSpec::Name(name)) => (Some(name.clone()), None, None),
        Some(crate::types::AgentProfileSpec::Full {
            profile,
            model,
            system_prompt,
            ..
        }) => (profile.clone(), model.clone(), system_prompt.clone()),
        None => (None, None, None),
    }
}

pub(crate) fn started_event(
    run_id: &str,
    node_uid: &str,
    task_id: &str,
    agent_session_id: &str,
) -> stream_publish::StreamPublishRequest {
    stream_publish::StreamPublishRequest {
        run_id: run_id.to_string(),
        stream: "agents.started".to_string(),
        data: json!({
            "task_id": task_id,
            "agent_session_id": agent_session_id,
            "node_uid": node_uid,
        }),
        node_uid: Some(node_uid.to_string()),
    }
}

pub(crate) fn failed_event(
    run_id: &str,
    node_uid: &str,
    error: &str,
) -> stream_publish::StreamPublishRequest {
    stream_publish::StreamPublishRequest {
        run_id: run_id.to_string(),
        stream: "agents.failed".to_string(),
        data: json!({
            "task_id": node_uid,
            "error": error,
        }),
        node_uid: Some(node_uid.to_string()),
    }
}

pub(crate) async fn reconcile_permits(deps: &Deps) -> Result<(), WorkflowError> {
    for permit in deps.internal_state.list_agent_permits().await? {
        if let Err(error) = reconcile_permit(deps, &permit).await {
            tracing::warn!(owner = %permit.owner, error = %error, "agent permit reconciliation deferred");
        }
    }
    Ok(())
}

async fn reconcile_permit(
    deps: &Deps,
    permit: &crate::internal_state::AgentPermit,
) -> Result<(), WorkflowError> {
    check_permit_inner(deps, permit, true).await?;
    Ok(())
}

pub(crate) async fn check_permit(
    deps: &Deps,
    permit: &crate::internal_state::AgentPermit,
) -> Result<String, WorkflowError> {
    check_permit_inner(deps, permit, false).await
}

async fn check_permit_inner(
    deps: &Deps,
    permit: &crate::internal_state::AgentPermit,
    stop_abandoned: bool,
) -> Result<String, WorkflowError> {
    let timeout_ms = deps.cfg().await.cleanup_timeout_ms;
    let Some(guard) = deps.locks.guard_bounded(&permit.run_id, timeout_ms).await else {
        return Ok("Run is busy; permit retained.".into());
    };
    let current = deps.internal_state.list_agent_permits().await?.into_iter()
        .find(|current| current.owner == permit.owner);
    if current.as_ref() != Some(permit) {
        return Ok("Permit changed during inspection; retained.".into());
    }
    if permit.dispatch_uncertain || permit.session_id.is_none() || permit.turn_id.is_none() {
        return Ok("Dispatch or turn identity is uncertain; retained.".into());
    }
    let session_id = permit.session_id.as_deref().expect("checked session identity");
    let run = state::get_run(&deps.iii, &permit.run_id).await?;
    if run.as_ref().is_some_and(|run| run.nodes.get(&permit.node_uid)
        .is_none_or(|checkpoint| checkpoint.retries != permit.attempt)) {
        return Ok("Node attempt no longer matches; retained.".into());
    }
    let task = state::get_agent_task_by_session(session_id).await?;
    if task.as_ref().is_some_and(|task| task.run_id != permit.run_id
        || task.node_uid != permit.node_uid || task.agent_session_id != session_id
        || task.turn_id != permit.turn_id || task.status == AgentTaskStatus::Pending) {
        return Ok("Task identity changed or retry is pending; retained.".into());
    }
    if task.is_none() && run.as_ref().is_some_and(|run| !run.status.is_terminal()) {
        return Ok("Active run has no matching task; retained.".into());
    }
    let abandoned = run.as_ref().is_none_or(|run| run.abort || run.status.is_terminal()
        || run.nodes.get(&permit.node_uid).is_some_and(|checkpoint|
            matches!(checkpoint.state, crate::types::NodeState::Failed | crate::types::NodeState::Cancelled)));
    if stop_abandoned && abandoned {
        let _ = deps.trigger_bounded(iii_sdk::protocol::TriggerRequest {
            function_id: "harness::stop".into(), payload: json!({"session_id": session_id}),
            action: None, timeout_ms: None,
        }, timeout_ms).await;
    }
    let status = match deps.trigger_bounded(iii_sdk::protocol::TriggerRequest {
        function_id: "harness::status".into(),
        payload: json!({"session_id": session_id, "verbose": true}),
        action: None, timeout_ms: None,
    }, timeout_ms).await {
        Ok(status) => status,
        Err(_) => return Ok("Harness status could not be verified; retained.".into()),
    };
    let terminal = status.get("status").and_then(Value::as_str)
        .filter(|status| matches!(*status, "completed" | "failed" | "cancelled"));
    if terminal.is_none() || status.get("turn_id").and_then(Value::as_str) != permit.turn_id.as_deref()
        || status.get("session_id").and_then(Value::as_str).is_some_and(|reported| reported != session_id) {
        return Ok("Harness did not confirm the same terminal session and turn; retained.".into());
    }
    if task.as_ref().is_some_and(|task| !agent_node_is_terminal(&task.status))
        && run.as_ref().is_some_and(|run| !run.status.is_terminal() && !run.abort
            && run.nodes.get(&permit.node_uid).is_some_and(|checkpoint|
                checkpoint.state == crate::types::NodeState::Running
                && checkpoint.session_id.as_deref() == Some(session_id)
                && checkpoint.turn_id == permit.turn_id)) {
        if !permit.event_claimed
            && !deps.internal_state.claim_agent_permit_event(&permit.owner, true).await? {
            return Ok("Permit could not be claimed; retained.".into());
        }
        handle_agent_event_inner(deps, AgentEventPayload {
            session_id: session_id.to_owned(), turn_id: permit.turn_id.clone(), event_type: None,
            status: terminal.map(str::to_owned), output: status.get("output").cloned(),
            result: status.get("result").cloned(),
            error: status.get("error").and_then(Value::as_str).map(str::to_owned), data: None,
        }, guard).await?;
        return Ok("Verified terminal event reconciled; any new retry retains its permit.".into());
    }
    if task.as_ref().is_some_and(|task| !agent_node_is_terminal(&task.status))
        && run.as_ref().is_some_and(|run| !run.status.is_terminal()) {
        return Ok("Active task does not match the running checkpoint; retained.".into());
    }
    let released = deps.internal_state.compare_and_release_agent_permit(permit).await?;
    Ok(if released { "Matching terminal harness verified; permit released." }
        else { "Permit changed before release; retained." }.into())
}

pub async fn handle_start(
    deps: &Deps,
    req: AgentStartRequest,
) -> Result<AgentStartResponse, WorkflowError> {
    let run_id = req.run_id.clone();
    let node_uid = req.node_uid.clone();
    let _guard = deps.locks.guard(&run_id).await;

    match start_agent_task(deps, req).await {
        Ok(response) => {
            drop(_guard);
            stream_publish::publish_best_effort(
                deps,
                vec![started_event(
                    &run_id,
                    &node_uid,
                    &response.task_id,
                    &response.agent_session_id,
                )],
            )
            .await;
            Ok(response)
        }
        Err(error) => {
            drop(_guard);
            stream_publish::publish_best_effort(
                deps,
                vec![failed_event(&run_id, &node_uid, &error.to_string())],
            )
            .await;
            Err(error)
        }
    }
}

pub async fn start_agent_task(
    deps: &Deps,
    req: AgentStartRequest,
) -> Result<AgentStartResponse, WorkflowError> {
    let AgentStartRequest {
        run_id,
        node_uid,
        spec,
        options,
    } = req;

    let mut run_record = state::get_run(&deps.iii, &run_id)
        .await?
        .ok_or_else(|| WorkflowError::State(format!("run '{run_id}' not found")))?;
    if run_record.abort || run_record.status.is_terminal() {
        return Err(WorkflowError::State("cannot dispatch an agent for a terminal run".into()));
    }

    let workflow_session_id = run_record
        .caller_session_id
        .clone()
        .unwrap_or_else(|| run_id.clone());

    let opts = options.unwrap_or(AgentRuntimeOptions {
        on_error: None,
        concurrency_group: None,
        model: None,
        provider: None,
        folder: None,
        max_turns: None,
        timeout_ms: None,
        functions: None,
        skills: None,
        system_prompt: None,
        system_prompt_strategy: None,
        stream: None,
        response: None,
        result: None,
    });

    let (agent_profile, profile_model, profile_system_prompt) = harness_identity(&spec);

    let mut prompt_parts = Vec::new();
    if let Some(p) = &spec.prompt {
        prompt_parts.push(p.clone());
    } else if let Some(m) = &spec.message {
        prompt_parts.push(m.clone());
    }

    if let Some(input_v) = &spec.input {
        if !input_v.is_null() {
            if let Some(s) = input_v.as_str() {
                prompt_parts.push(format!("Input:\n{}", s));
            } else {
                let json_str =
                    serde_json::to_string_pretty(input_v).unwrap_or_else(|_| input_v.to_string());
                prompt_parts.push(format!("Input Data:\n```json\n{}\n```", json_str));
            }
        }
    }

    if let Some(instruction) = response_prompt(opts.response.as_ref()) {
        prompt_parts.push(instruction);
    }

    let prompt_msg = if prompt_parts.is_empty() {
        "Please process the task.".to_string()
    } else {
        prompt_parts.join("\n\n")
    };

    let model = opts
        .model
        .as_ref()
        .map(|value| {
            value.as_str().map(str::to_owned).ok_or_else(|| {
                WorkflowError::State("agentOptions.model must resolve to a string".to_string())
            })
        })
        .transpose()?
        .or(profile_model);
    let provider = opts
        .provider
        .as_ref()
        .map(|value| {
            value.as_str().map(str::to_owned).ok_or_else(|| {
                WorkflowError::State("agentOptions.provider must resolve to a string".to_string())
            })
        })
        .transpose()?;
    let mut harness_options = harness_stream_options(&run_id);

    if let Some(opts_obj) = harness_options.as_object_mut() {
        if let Some(turns) = opts.max_turns {
            opts_obj.insert("max_turns".to_string(), json!(turns));
        }
        if let Some(funcs) = &opts.functions {
            opts_obj.insert("functions".to_string(), json!(funcs));
        }
        if let Some(skills) = &opts.skills {
            opts_obj.insert("skills".to_string(), json!(skills));
        }
        let system_prompt = opts
            .system_prompt
            .as_ref()
            .or(profile_system_prompt.as_ref());
        if agent_profile.is_none() {
            if let Some(system_prompt) = system_prompt {
                opts_obj.insert("system_prompt".to_string(), json!(system_prompt));
            }
            if let Some(strategy) = &opts.system_prompt_strategy {
                opts_obj.insert("system_prompt_strategy".to_string(), json!(strategy));
            }
        } else if system_prompt.is_some() {
            tracing::warn!(
                run_id = %run_id,
                node_uid = %node_uid,
                agent = ?agent_profile,
                "ignoring custom system prompt because the harness agent profile supplies the child identity"
            );
        }
    }

    let existing_session_id = if opts.concurrency_group.is_some() {
        None
    } else {
        run_record.agent_session_id.clone()
    };
    validate_folder(opts.folder.as_deref(), existing_session_id.is_some())?;
    let (function_id, mut harness_payload) = if let Some(session_id) = existing_session_id.as_deref() {
        if let (Some(agent_profile), Some(options_obj)) =
            (agent_profile.as_deref(), harness_options.as_object_mut())
        {
            options_obj.insert("agent".to_string(), json!(agent_profile));
        }
        (
            "harness::send",
            send_payload(
                session_id,
                &prompt_msg,
                model.as_deref(),
                provider.as_deref(),
                harness_options,
            ),
        )
    } else {
        (
            "harness::spawn",
            spawn_payload(
                agent_profile.as_deref(),
                model.as_deref(),
                provider.as_deref(),
                opts.folder.as_deref(),
                &prompt_msg,
                harness_options,
                harness_parent_session_id(run_record.caller_session_id.as_deref()),
            ),
        )
    };

    let images: Vec<crate::types::AgentImageInput> = match &spec.images {
        None => Vec::new(),
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| {
            WorkflowError::State(format!("AGENT_IMAGE_INVALID: {error}"))
        })?,
    };
    attach_images(
        &mut harness_payload,
        if existing_session_id.is_some() { "message" } else { "task" },
        &images,
    )?;

    tracing::info!(
        run_id = %run_id,
        node_uid = %node_uid,
        function_id,
        session_id = ?existing_session_id,
        "starting harness agent turn"
    );

    let dispatch_timeout_ms = opts
        .timeout_ms
        .unwrap_or(deps.cfg().await.dispatch_timeout_ms);
    let mut permit = opts.concurrency_group.as_ref().map(|group| {
        let key = group.key.as_str().filter(|key| !key.trim().is_empty())
            .ok_or_else(|| WorkflowError::State("concurrencyGroup.key must resolve to a nonempty string".into()))?;
        let limit = group.limit.as_u64().filter(|limit| *limit > 0 && *limit <= 9_007_199_254_740_991)
            .ok_or_else(|| WorkflowError::State("concurrencyGroup.limit must resolve to a positive safe integer".into()))?;
        let attempt = run_record.nodes.get(&node_uid).map(|checkpoint| checkpoint.retries).unwrap_or(0);
        Ok::<_, WorkflowError>(crate::internal_state::AgentPermit {
            owner: serde_json::to_string(&(&run_id, &node_uid, attempt))
                .map_err(|error| WorkflowError::State(error.to_string()))?,
            key: key.to_owned(), limit, run_id: run_id.clone(), node_uid: node_uid.clone(), attempt,
            session_id: None, turn_id: None, dispatch_uncertain: true, event_claimed: false,
        })
    }).transpose()?;
    if let Some(permit) = &permit {
        if !deps.internal_state.acquire_agent_permit(permit).await? {
            return Err(WorkflowError::AgentCapacityDenied);
        }
    }
    let harness_res = deps
        .trigger_bounded(
            iii_sdk::protocol::TriggerRequest {
                function_id: function_id.to_string(),
                payload: harness_payload,
                action: None,
                timeout_ms: None,
            },
            dispatch_timeout_ms,
        )
        .await;

    let (agent_session_id, turn_id) = match harness_res {
        Ok(res) => match existing_session_id.as_deref() {
            Some(session_id) => send_ids(&res, session_id)?,
            None => spawn_ids(&res)?,
        },
        Err(e) => {
            let err_msg = format!("{function_id} failed: {e}");
            tracing::error!(run_id = %run_id, node_uid = %node_uid, error = %err_msg);
            return Err(WorkflowError::Trigger(err_msg));
        }
    };

    if let Some(permit) = &mut permit {
        permit.session_id = Some(agent_session_id.clone());
        permit.turn_id = turn_id.clone();
        permit.dispatch_uncertain = false;
        deps.internal_state.bind_agent_permit(permit).await?;
    }

    if run_record.agent_session_id.is_none() {
        run_record.agent_session_id = Some(agent_session_id.clone());
        run_record.updated_at = deps.now_ms();
        state::put_run(&deps.iii, &run_record).await?;
    }

    let task_id = format!("agt_{}", crate::ids::new_trace_id());
    let now = deps.now_ms();
    let message_stream_enabled = opts
        .stream
        .as_ref()
        .and_then(|stream| stream.enabled)
        .unwrap_or(true);

    let task_record = AgentTaskRecord {
        task_id: task_id.clone(),
        run_id: run_id.clone(),
        node_uid: node_uid.clone(),
        workflow_session_id,
        agent_session_id: agent_session_id.clone(),
        turn_id: turn_id.clone(),
        message_stream_enabled: Some(message_stream_enabled),
        parent_session_id: run_record.caller_session_id,
        status: AgentTaskStatus::Running,
        created_at: now,
        updated_at: now,
        output_ref: None,
        final_result: None,
        error: None,
        options_hash: format!("{:x}", crate::ids::now_ms()),
        stream_name: "nworkflow".to_string(),
        stream_scope_id: run_id.clone(),
        response: opts.response.clone(),
        response_attempts: 0,
    };

    state::put_agent_task(&task_record).await?;

    Ok(AgentStartResponse {
        task_id,
        agent_session_id,
        turn_id,
        status: AgentTaskStatus::Running,
    })
}

pub async fn handle_agent_event(
    deps: &Deps,
    payload: AgentEventPayload,
) -> Result<(), WorkflowError> {
    let Some(task) = state::get_agent_task_by_session(&payload.session_id).await? else {
        return Ok(());
    };
    let _guard = deps.locks.guard(&task.run_id).await;
    let permit = deps.internal_state.list_agent_permits().await?.into_iter()
        .find(|permit| permit.run_id == task.run_id && permit.node_uid == task.node_uid
            && permit.session_id.as_deref() == Some(&task.agent_session_id));
    if let Some(permit) = &permit {
        if !deps.internal_state.claim_agent_permit_event(&permit.owner, true).await? {
            return Ok(());
        }
    }
    handle_agent_event_inner(deps, payload, _guard).await
}

async fn clear_event_claim(deps: &Deps, task: &AgentTaskRecord) -> Result<(), WorkflowError> {
    for permit in deps.internal_state.list_agent_permits().await? {
        if permit.run_id == task.run_id && permit.node_uid == task.node_uid
            && permit.session_id.as_deref() == Some(&task.agent_session_id)
        {
            deps.internal_state.claim_agent_permit_event(&permit.owner, false).await?;
        }
    }
    Ok(())
}

async fn handle_agent_event_inner(
    deps: &Deps,
    mut payload: AgentEventPayload,
    _guard: tokio::sync::OwnedMutexGuard<()>,
) -> Result<(), WorkflowError> {
    let Some(mut task) = state::get_agent_task_by_session(&payload.session_id).await? else {
        return Ok(());
    };
    let Some(current_task) = state::get_agent_task(&task.task_id).await? else {
        clear_event_claim(deps, &task).await?;
        return Ok(());
    };
    task = current_task;
    if agent_node_is_terminal(&task.status) || task.status == AgentTaskStatus::Pending {
        clear_event_claim(deps, &task).await?;
        return Ok(());
    }
    let grouped = deps.internal_state.list_agent_permits().await?.iter()
        .any(|permit| permit.run_id == task.run_id && permit.node_uid == task.node_uid);

    let status_timeout_ms = deps.cfg().await.dispatch_timeout_ms;
    let event_turn_id = payload.turn_id.clone();
    let mut status_refreshed = false;
    if let Ok(status) = deps
        .trigger_bounded(
            iii_sdk::protocol::TriggerRequest {
                function_id: "harness::status".to_string(),
                payload: json!({
                    "session_id": payload.session_id,
                    "verbose": true,
                }),
                action: None,
                timeout_ms: None,
            },
            status_timeout_ms,
        )
        .await
    {
        status_refreshed = true;
        let reported_status = status
            .get("status")
            .and_then(Value::as_str)
            .map(str::to_owned);
        payload.status = if grouped { reported_status } else { reported_status.or(payload.status) };
        let reported_turn_id = status
            .get("turn_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        payload.turn_id = if grouped { reported_turn_id } else { reported_turn_id.or(payload.turn_id) };
        payload.result = status
            .get("result")
            .cloned()
            .or_else(|| status.get("output").cloned())
            .or(payload.result);
        payload.error = status
            .get("result_error")
            .or_else(|| status.get("error"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or(payload.error);
    }

    if grouped && status_refreshed && task.turn_id.is_some() && payload.turn_id != task.turn_id {
        clear_event_claim(deps, &task).await?;
        return Ok(());
    }
    if event_is_stale(
        task.turn_id.as_deref(),
        event_turn_id.as_deref(),
        status_refreshed,
    ) {
        tracing::debug!(
            session_id = %payload.session_id,
            expected_turn_id = ?task.turn_id,
            event_turn_id = ?event_turn_id,
            "ignoring stale harness event"
        );
        clear_event_claim(deps, &task).await?;
        return Ok(());
    }
    if status_refreshed && payload.turn_id.is_some() {
        task.turn_id = payload.turn_id.clone();
    }

    let now = deps.now_ms();
    let raw_event_type = payload.event_type.as_deref().unwrap_or("message");
    let mapped_stream_name = match raw_event_type {
        "started" | "turn-started" => "agents.started",
        "completed" | "turn-completed" => "agents.completed",
        "failed" => "agents.failed",
        "cancelled" => "agents.cancelled",
        "tool-call" | "tool_call" => "agents.tool-call",
        "tool-result" | "tool_result" => "agents.tool-result",
        "progress" => "agents.progress",
        _ => "agents.message",
    };

    let is_terminal = (!grouped || status_refreshed) && ((!status_refreshed && matches!(
        mapped_stream_name,
        "agents.completed" | "agents.failed" | "agents.cancelled"
    )) || payload.status.as_deref() == Some("completed")
        || payload.status.as_deref() == Some("failed")
        || payload.status.as_deref() == Some("cancelled"));

    if is_terminal {
        let node_uid = task_node_uid(&task).to_string();
        let mut response_validation_failed = false;
        if payload.status.as_deref() == Some("failed") || (!status_refreshed && mapped_stream_name == "agents.failed") {
            task.status = AgentTaskStatus::Failed;
            task.error = payload
                .error
                .clone()
                .or_else(|| Some("agent task failed".to_string()));
        } else if payload.status.as_deref() == Some("cancelled")
            || (!status_refreshed && mapped_stream_name == "agents.cancelled")
        {
            task.status = AgentTaskStatus::Cancelled;
        } else {
            task.status = AgentTaskStatus::Completed;
            match normalize_agent_result(
                payload.result.clone().or_else(|| payload.output.clone()),
                task.response.as_ref(),
            ) {
                Ok(result) => task.final_result = result,
                Err(error) => {
                    let max_attempts = task
                        .response
                        .as_ref()
                        .and_then(|response| response.max_attempts)
                        .unwrap_or(2);
                    let run_active = state::get_run(&deps.iii, &task.run_id).await?
                        .is_some_and(|run| !run.status.is_terminal() && !run.abort && run.nodes.get(&node_uid)
                            .is_some_and(|checkpoint| checkpoint.state == crate::types::NodeState::Running));
                    let should_retry = run_active && task
                        .response
                        .as_ref()
                        .map(|response| response.on_invalid.as_deref() == Some("retry"))
                        .unwrap_or(false)
                        && task.response_attempts < max_attempts;

                    if should_retry {
                        let response = task.response.as_ref().expect("retry requires response");
                        let retry_message = validation_feedback(&error, response);
                        let retry_payload = send_payload(
                            &task.agent_session_id,
                            &retry_message,
                            None,
                            None,
                            harness_stream_options(&task.stream_scope_id),
                        );
                        for mut permit in deps.internal_state.list_agent_permits().await? {
                            if permit.run_id == task.run_id && permit.node_uid == node_uid {
                                permit.dispatch_uncertain = true;
                                deps.internal_state.bind_agent_permit(&permit).await?;
                            }
                        }
                        task.status = AgentTaskStatus::Pending;
                        task.response_attempts += 1;
                        state::put_agent_task(&task).await?;
                        let retry_result = deps
                            .trigger_bounded(
                                iii_sdk::protocol::TriggerRequest {
                                    function_id: "harness::send".to_string(),
                                    payload: retry_payload,
                                    action: None,
                                    timeout_ms: None,
                                },
                                deps.cfg().await.dispatch_timeout_ms,
                            )
                            .await
                            .map_err(|send_error| {
                                WorkflowError::Trigger(format!(
                                    "harness::send validation retry failed: {send_error}"
                                ))
                            })
                            .and_then(|result| send_ids(&result, &task.agent_session_id));
                        match retry_result {
                            Ok((_, retry_turn_id)) => {
                                task.turn_id = retry_turn_id;
                                task.status = AgentTaskStatus::Running;
                                task.error = None;
                                for mut permit in deps.internal_state.list_agent_permits().await? {
                                    if permit.run_id == task.run_id && permit.node_uid == node_uid {
                                        permit.turn_id = task.turn_id.clone();
                                        permit.dispatch_uncertain = false;
                                        deps.internal_state.bind_agent_permit(&permit).await?;
                                    }
                                }
                            }
                            Err(send_error) => {
                                task.status = AgentTaskStatus::Failed;
                                task.error = Some(send_error.to_string());
                                response_validation_failed = true;
                            }
                        }
                    } else {
                        task.status = AgentTaskStatus::Failed;
                        task.error = Some(error);
                        response_validation_failed = true;
                    }
                }
            }
        }

        task.updated_at = now;
        state::put_agent_task(&task).await?;

        if !agent_node_is_terminal(&task.status) {
            let mut run = state::get_run(&deps.iii, &task.run_id)
                .await?
                .ok_or_else(|| WorkflowError::State(format!("run '{}' not found", task.run_id)))?;
            if let Some(checkpoint) = run.nodes.get_mut(&node_uid) {
                if checkpoint.state == crate::types::NodeState::Running {
                    checkpoint.turn_id = task.turn_id.clone();
                    checkpoint.pending_at = Some(now);
                }
            }
            run.updated_at = now;
            state::put_run(&deps.iii, &run).await?;
            clear_event_claim(deps, &task).await?;
            drop(_guard);
            let _ = stream_publish::handle(
                deps,
                stream_publish::StreamPublishRequest {
                    run_id: task.run_id.clone(),
                    stream: "agents.started".to_string(),
                    data: json!({
                        "task_id": task.task_id,
                        "node_uid": node_uid,
                        "agent_session_id": task.agent_session_id,
                        "turn_id": task.turn_id,
                        "response_attempts": task.response_attempts,
                        "status": task.status,
                    }),
                    node_uid: Some(node_uid),
                },
            )
            .await;
            return Ok(());
        }

        for permit in deps.internal_state.list_agent_permits().await? {
            if permit.run_id == task.run_id && permit.node_uid == node_uid
                && permit.session_id.as_deref() == Some(&task.agent_session_id)
                && permit.turn_id == task.turn_id && !permit.dispatch_uncertain
            {
                deps.internal_state.compare_and_release_agent_permit(&permit).await?;
            }
        }

        if response_validation_failed {
            let mut run = state::get_run(&deps.iii, &task.run_id)
                .await?
                .ok_or_else(|| WorkflowError::State(format!("run '{}' not found", task.run_id)))?;
            if let Some(checkpoint) = run.nodes.get_mut(&node_uid) {
                checkpoint.session_id = None;
                checkpoint.turn_id = None;
            }
            run.updated_at = now;
            state::put_run(&deps.iii, &run).await?;
        }

        clear_event_claim(deps, &task).await?;
        drop(_guard);

        // Publish stream event
        let _ = stream_publish::handle(
            deps,
            stream_publish::StreamPublishRequest {
                run_id: task.run_id.clone(),
                stream: if response_validation_failed {
                    "agents.failed".to_string()
                } else {
                    mapped_stream_name.to_string()
                },
                data: json!({
                    "task_id": task.task_id,
                    "node_uid": node_uid,
                    "agent_session_id": task.agent_session_id,
                    "status": task.status,
                    "result": task.final_result,
                    "error": task.error
                }),
                node_uid: Some(node_uid.clone()),
            },
        )
        .await;

        // Wake node completion
        let completion_event = node_completed::NodeCompletedEvent {
            run_id: task.run_id.clone(),
            node_uid,
            trace_id: None,
            function_id: Some("harness::spawn".to_string()),
            runtime: Some("agent".to_string()),
            result: task.final_result.clone(),
            result_error: task.error.clone(),
            attempt: None,
        };

        node_completed::handle(deps, completion_event).await?;
    } else {
        let node_uid = task_node_uid(&task).to_string();
        // Non-terminal event - update timestamp & publish event
        task.updated_at = now;
        state::put_agent_task(&task).await?;

        clear_event_claim(deps, &task).await?;
        drop(_guard);
        let _ = stream_publish::handle(
            deps,
            stream_publish::StreamPublishRequest {
                run_id: task.run_id.clone(),
                stream: mapped_stream_name.to_string(),
                data: payload.data.unwrap_or_else(|| {
                    json!({
                        "task_id": task.task_id,
                        "node_uid": node_uid,
                        "agent_session_id": task.agent_session_id,
                        "turn_id": payload.turn_id,
                        "output": payload.output,
                    })
                }),
                node_uid: Some(node_uid),
            },
        )
        .await;
    }

    Ok(())
}

pub async fn handle_agent_message_updated(
    deps: &Deps,
    payload: AgentMessageUpdatedPayload,
) -> Result<(), WorkflowError> {
    let Some(task) = state::get_agent_task_by_session(&payload.session_id).await? else {
        return Ok(());
    };
    if !message_stream_enabled(&task) {
        return Ok(());
    }

    let event_turn_id = payload
        .origin
        .as_ref()
        .and_then(|origin| origin.get("turn_id"))
        .and_then(Value::as_str);
    if let Some(expected_turn_id) = task.turn_id.as_deref() {
        if event_turn_id != Some(expected_turn_id) {
            tracing::debug!(
                session_id = %payload.session_id,
                entry_id = %payload.entry_id,
                expected_turn_id,
                event_turn_id = ?event_turn_id,
                "ignoring assistant revision from another harness turn"
            );
            return Ok(());
        }
    }

    let node_uid = task_node_uid(&task).to_string();
    stream_publish::handle(
        deps,
        stream_publish::StreamPublishRequest {
            run_id: task.run_id.clone(),
            stream: "agents.message.updated".to_string(),
            data: json!({
                "task_id": task.task_id,
                "node_uid": node_uid,
                "agent_session_id": task.agent_session_id,
                "turn_id": event_turn_id,
                "entry_id": payload.entry_id,
                "revision": payload.revision,
                "message": payload.message,
                "origin": payload.origin,
                "timestamp": payload.timestamp,
            }),
            node_uid: Some(node_uid),
        },
    )
    .await
}

pub async fn handle_agent_message_added(
    deps: &Deps,
    payload: AgentMessageAddedPayload,
) -> Result<(), WorkflowError> {
    let Some(task) = state::get_agent_task_by_session(&payload.session_id).await? else {
        return Ok(());
    };
    if !message_stream_enabled(&task) {
        return Ok(());
    }

    let event_turn_id = payload
        .origin
        .as_ref()
        .and_then(|origin| origin.get("turn_id"))
        .and_then(Value::as_str);
    if let Some(expected_turn_id) = task.turn_id.as_deref() {
        if event_turn_id != Some(expected_turn_id) {
            return Ok(());
        }
    }

    let node_uid = task_node_uid(&task).to_string();
    stream_publish::handle(
        deps,
        stream_publish::StreamPublishRequest {
            run_id: task.run_id.clone(),
            stream: "agents.message.added".to_string(),
            data: json!({
                "task_id": task.task_id,
                "node_uid": node_uid,
                "agent_session_id": task.agent_session_id,
                "turn_id": event_turn_id,
                "entry_id": payload.entry_id,
                "parent_id": payload.parent_id,
                "message": payload.message,
                "origin": payload.origin,
                "timestamp": payload.timestamp,
            }),
            node_uid: Some(node_uid),
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::types::{AgentInvocationSpec, AgentResponseSpec, AgentTaskStatus};
    use serde_json::json;

    #[test]
    fn json_schema_nullable_date_accepts_unknown_or_null_but_rejects_other_types() {
        let schema = json!({ "type": "object", "properties": { "event_date": { "type": ["string", "null"] } } });
        for date in [json!(null), json!("unknown"), json!("2026-10-01")] {
            assert!(
                super::validate_json_schema(&json!({ "event_date": date }), &schema, "$").is_ok()
            );
        }
        for date in [json!(42), json!(true)] {
            assert!(
                super::validate_json_schema(&json!({ "event_date": date }), &schema, "$").is_err()
            );
        }
    }

    #[test]
    fn harness_stream_stays_local_for_nested_workflows() {
        let options = super::harness_stream_options("r_child");
        let spawned = super::spawn_payload(None, None, None, None, "prompt", options.clone(), None);
        let retried = super::send_payload("session", "retry", None, None, options);
        assert_eq!(spawned["options"]["stream"]["session_id"], "r_child");
        assert_eq!(retried["options"]["stream"]["session_id"], "r_child");
    }

    #[test]
    fn message_triggers_do_not_require_harness_parent_metadata() {
        let updated = super::message_updated_trigger_config();
        let added = super::message_added_trigger_config();

        assert!(updated.get("metadata").is_none());
        assert!(added.get("metadata").is_none());
        assert_eq!(updated["roles"], json!(["assistant"]));
        assert_eq!(added["roles"], json!(["assistant", "function_result"]));
    }

    #[test]
    fn response_format_retry_keeps_agent_node_running() {
        assert!(!super::agent_node_is_terminal(&AgentTaskStatus::Pending));
        assert!(!super::agent_node_is_terminal(&AgentTaskStatus::Running));
        assert!(super::agent_node_is_terminal(&AgentTaskStatus::Completed));
        assert!(super::agent_node_is_terminal(&AgentTaskStatus::Failed));
        assert!(super::agent_node_is_terminal(&AgentTaskStatus::Cancelled));
    }

    #[test]
    fn refreshed_harness_status_accepts_fast_retry_completion() {
        assert!(super::event_is_stale(
            Some("t_previous"),
            Some("t_retry"),
            false
        ));
        assert!(!super::event_is_stale(
            Some("t_previous"),
            Some("t_retry"),
            true
        ));
    }

    #[test]
    fn json_response_parses_fenced_output_and_validates_required_fields() {
        let response = AgentResponseSpec {
            format: Some("json".to_string()),
            schema: Some(json!({
                "type": "object",
                "required": ["value"],
                "properties": { "value": { "type": "string" } }
            })),
            on_invalid: None,
            max_attempts: None,
        };

        let result = super::normalize_agent_result(
            Some(json!("```json\n{\"value\":\"yes\"}\n```")),
            Some(&response),
        )
        .expect("valid JSON response");

        assert_eq!(result.expect("result")["value"], "yes");
    }

    #[test]
    fn json_response_rejects_missing_required_fields() {
        let response = AgentResponseSpec {
            format: Some("json".to_string()),
            schema: Some(json!({ "type": "object", "required": ["value"] })),
            on_invalid: None,
            max_attempts: None,
        };

        let error = super::normalize_agent_result(Some(json!({ "other": true })), Some(&response))
            .expect_err("missing required field must fail");

        assert!(error.contains("$.value is required"));
    }

    #[test]
    fn json_response_can_keep_invalid_raw_output_when_configured() {
        let response = AgentResponseSpec {
            format: Some("json".to_string()),
            schema: Some(json!({ "type": "object" })),
            on_invalid: Some("raw".to_string()),
            max_attempts: None,
        };

        let result = super::normalize_agent_result(Some(json!("not-json")), Some(&response))
            .expect("raw fallback is configured")
            .expect("result");

        assert_eq!(result, json!("not-json"));
    }

    #[test]
    fn response_prompt_includes_schema_and_json_only_instruction() {
        let response = AgentResponseSpec {
            format: Some("json".to_string()),
            schema: Some(json!({ "type": "object", "required": ["value"] })),
            on_invalid: Some("retry".to_string()),
            max_attempts: Some(2),
        };

        let prompt = super::response_prompt(Some(&response)).expect("JSON prompt");

        assert!(prompt.contains("Return only valid JSON"));
        assert!(prompt.contains("\"required\""));
        assert!(prompt.contains("\"value\""));
    }

    #[test]
    fn spawn_ids_reads_harness_child_ids() {
        let (session_id, turn_id) = super::spawn_ids(&json!({
            "child_session_id": "s_child",
            "child_turn_id": "t_child"
        }))
        .expect("valid spawn response");

        assert_eq!(session_id, "s_child");
        assert_eq!(turn_id.as_deref(), Some("t_child"));
    }

    #[test]
    fn spawn_ids_rejects_malformed_success() {
        let error = super::spawn_ids(&json!({ "child_turn_id": "t_child" }))
            .expect_err("missing session id must fail");

        assert!(error.to_string().contains("child_session_id"));
    }

    #[test]
    fn send_ids_requires_turn_id_and_reuses_session() {
        let (session_id, turn_id) = super::send_ids(&json!({ "turn_id": "t_next" }), "s_shared")
            .expect("valid send response");

        assert_eq!(session_id, "s_shared");
        assert_eq!(turn_id.as_deref(), Some("t_next"));
        assert!(super::send_ids(&json!({}), "s_shared").is_err());
    }

    #[test]
    fn session_message_update_parses_thinking_blocks() {
        let payload: super::AgentMessageUpdatedPayload = serde_json::from_value(json!({
            "session_id": "s_agent",
            "entry_id": "e_assistant",
            "revision": 3,
            "origin": { "turn_id": "t_agent" },
            "timestamp": 123,
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "thinking", "text": "Checking the input" },
                    { "type": "text", "text": "Partial answer" },
                    {
                        "type": "function_call",
                        "id": "call_1",
                        "function_id": "lookup",
                        "arguments": { "id": 42 }
                    }
                ]
            }
        }))
        .expect("valid session message update");

        assert_eq!(payload.revision, 3);
        assert_eq!(payload.message["content"][0]["type"], "thinking");
        assert_eq!(payload.message["content"][2]["type"], "function_call");
    }

    #[test]
    fn existing_agent_tasks_keep_message_streaming_enabled() {
        let mut task: crate::types::AgentTaskRecord = serde_json::from_value(json!({
            "task_id": "task-1",
            "run_id": "run-1",
            "workflow_session_id": "run-1",
            "agent_session_id": "s_agent",
            "status": "running",
            "created_at": 1,
            "updated_at": 1,
            "options_hash": "hash",
            "stream_name": "nworkflow",
            "stream_scope_id": "run-1"
        }))
        .expect("legacy task record");

        assert!(super::message_stream_enabled(&task));
        task.message_stream_enabled = Some(false);
        assert!(!super::message_stream_enabled(&task));
    }

    #[test]
    fn image_messages_preserve_text_and_native_image_blocks_for_spawn_and_send() {
        let images = vec![crate::types::AgentImageInput {
            mime: "image/jpeg".to_string(),
            data: "/9j/2Q==".to_string(),
        }];
        for field in ["task", "message"] {
            let mut payload = json!({ field: "Analyze boundaries", "model": "vision-model" });
            super::attach_images(&mut payload, field, &images).unwrap();
            assert_eq!(payload[field]["role"], "user");
            assert_eq!(payload[field]["content"][0], json!({ "type": "text", "text": "Analyze boundaries" }));
            assert_eq!(payload[field]["content"][1], json!({ "type": "image", "mime": "image/jpeg", "data": "/9j/2Q==" }));
            assert!(payload[field]["timestamp"].is_number());
            assert_eq!(payload["model"], "vision-model");
        }
    }

    #[test]
    fn text_only_messages_remain_strings_and_invalid_images_fail_explicitly() {
        let mut payload = json!({ "task": "text" });
        super::attach_images(&mut payload, "task", &[]).unwrap();
        assert_eq!(payload["task"], "text");
        for (mime, data) in [("text/plain", "AAAA"), ("image/jpeg", ""), ("image/png", "https://example.test/image.png")] {
            let images = vec![crate::types::AgentImageInput { mime: mime.into(), data: data.into() }];
            assert!(super::attach_images(&mut payload, "task", &images).is_err());
        }
        let images = vec![crate::types::AgentImageInput { mime: "image/jpeg".into(), data: "AAAA".into() }; 9];
        assert!(super::attach_images(&mut payload, "task", &images).is_err());
    }

    #[test]
    fn harness_spawn_payload_uses_required_task_field() {
        let payload = super::spawn_payload(
            Some("analyst"),
            Some("test-model"),
            Some("test-provider"),
            Some("/workspace/project"),
            "Analyze this report",
            json!({}),
            Some("workflow-session"),
        );

        assert_eq!(payload["task"], "Analyze this report");
        assert!(payload.get("message").is_none());
        assert_eq!(payload["agent"], "analyst");
        assert_eq!(payload["model"], "test-model");
        assert_eq!(payload["provider"], "test-provider");
        assert_eq!(payload["filesystem_root"], "/workspace/project");
        assert_eq!(payload["parent_session_id"], "workflow-session");
    }

    #[test]
    fn harness_spawn_payload_omits_agent_for_ad_hoc_identity() {
        let payload = super::spawn_payload(
            None,
            Some("test-model"),
            None,
            None,
            "Analyze this report",
            json!({ "system_prompt": "You are an analyst." }),
            Some("workflow-session"),
        );

        assert!(payload.get("agent").is_none());
        assert_eq!(payload["model"], "test-model");
        assert_eq!(payload["options"]["system_prompt"], "You are an analyst.");
    }

    #[test]
    fn harness_spawn_payload_never_combines_agent_and_system_prompt() {
        let payload = super::spawn_payload(
            Some("analyst"),
            Some("test-model"),
            None,
            None,
            "Analyze this report",
            json!({
                "system_prompt": "Conflicting identity",
                "system_prompt_strategy": "override"
            }),
            Some("workflow-session"),
        );

        assert_eq!(payload["agent"], "analyst");
        assert!(payload["options"].get("system_prompt").is_none());
        assert!(payload["options"].get("system_prompt_strategy").is_none());
    }

    #[test]
    fn harness_spawn_payload_omits_parent_for_top_level_workflows() {
        let payload = super::spawn_payload(
            Some("analyst"),
            Some("test-model"),
            None,
            None,
            "Analyze this report",
            json!({}),
            None,
        );

        assert!(payload.get("parent_session_id").is_none());
    }

    #[test]
    fn workflow_child_session_is_not_used_as_harness_parent() {
        assert_eq!(
            super::harness_parent_session_id(Some("wf_r_abc_node-0")),
            None
        );
        assert_eq!(
            super::harness_parent_session_id(Some("s_harness_parent")),
            Some("s_harness_parent")
        );
    }

    #[test]
    fn harness_send_payload_uses_top_level_provider() {
        let payload = super::send_payload(
            "agent-session",
            "Continue",
            Some("test-model"),
            Some("test-provider"),
            json!({ "max_turns": 4 }),
        );

        assert_eq!(payload["session_id"], "agent-session");
        assert_eq!(payload["model"], "test-model");
        assert_eq!(payload["provider"], "test-provider");
        assert!(payload["options"].get("provider").is_none());
    }

    #[test]
    fn agent_folder_must_be_absolute_and_set_before_session_creation() {
        assert!(super::validate_folder(Some("relative/project"), false).is_err());
        assert!(super::validate_folder(Some("/workspace/project"), true).is_err());
        assert!(super::validate_folder(Some("/workspace/project"), false).is_ok());
        assert!(super::validate_folder(None, true).is_ok());
    }

    #[test]
    fn ui_agent_id_is_not_a_harness_profile() {
        let spec: AgentInvocationSpec = serde_json::from_value(json!({
            "agent": {
                "id": "analyst",
                "display": { "name": "Insight Analyst" }
            }
        }))
        .expect("valid agent spec");

        let (agent_profile, _, _) = super::harness_identity(&spec);
        assert!(agent_profile.is_none());
    }

    #[test]
    fn explicit_profile_is_used_as_harness_agent() {
        let spec: AgentInvocationSpec = serde_json::from_value(json!({
            "agent": {
                "id": "analyst-node",
                "profile": "analyst-profile"
            }
        }))
        .expect("valid agent spec");

        let (agent_profile, _, _) = super::harness_identity(&spec);
        assert_eq!(agent_profile.as_deref(), Some("analyst-profile"));
    }

    #[test]
    fn started_event_contains_agent_correlation() {
        let event = super::started_event("run-1", "agent-node", "task-1", "session-1");

        assert_eq!(event.run_id, "run-1");
        assert_eq!(event.stream, "agents.started");
        assert_eq!(event.node_uid.as_deref(), Some("agent-node"));
        assert_eq!(event.data["task_id"], "task-1");
        assert_eq!(event.data["agent_session_id"], "session-1");
    }

    #[test]
    fn failed_event_contains_start_error() {
        let event = super::failed_event("run-1", "agent-node", "spawn rejected");

        assert_eq!(event.run_id, "run-1");
        assert_eq!(event.stream, "agents.failed");
        assert_eq!(event.node_uid.as_deref(), Some("agent-node"));
        assert_eq!(event.data["task_id"], "agent-node");
        assert_eq!(event.data["error"], "spawn rejected");
    }
}
