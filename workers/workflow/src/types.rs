use std::collections::{BTreeMap, BTreeSet};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Enums
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Running,
    AwaitingNodes,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Pending,
    Running,
    Done,
    Failed,
    Cancelled,
}

/// Runtime environment for a function.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum FunctionRuntime {
    NodeJS,
    Python,
    Rust,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum NodeResultReturnType {
    #[default]
    Memory,
    Store,
    Stream,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum NodeMemoryFailPolicy {
    Store,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum NodeInputReturnType {
    #[default]
    Memory,
    Store,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct NodeInputSpec {
    /// Input transport/storage policy for this node.
    #[serde(default)]
    pub return_type: NodeInputReturnType,
    /// Behavior when memory handoff fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_memory_fail: Option<NodeMemoryFailPolicy>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct NodeResultSpec {
    /// Result transport/storage policy for this node.
    #[serde(default)]
    pub return_type: NodeResultReturnType,
    /// Optional chunk size hint for stream mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_chunk_size: Option<u32>,
    /// Behavior when memory handoff fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_memory_fail: Option<NodeMemoryFailPolicy>,
}

// ---------------------------------------------------------------------------
// Workflow definition types
// ---------------------------------------------------------------------------

/// A declarative multi-agent DAG. Nodes are sub-agents, `depends_on` are the
/// edges, `fanout` runs a node once per item of an upstream array (with a
/// `depends_on` join acting as the barrier), and `output` picks which node's
/// result the run returns. Each node runs as its own harness session, so a run
/// is durable and crash-resumable. Submit via `nworkflow::start`, which returns
/// a run_id immediately; supply `notify` to be pushed the outcome when the run
/// finishes, or poll `nworkflow::status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowDef {
    /// Schema version. Defaults to `1` (the only supported version) when omitted,
    /// so callers never need to send it.
    #[serde(default = "default_def_version")]
    pub version: u32,
    /// Nodes keyed by node id. A node id must not contain `#`, `.`, or `/` (reserved
    /// for fanout-item / over-path parsing and result-key composition). The graph
    /// formed by every node's `depends_on` must be acyclic.
    pub nodes: BTreeMap<String, NodeDef>,
    /// Which node's result the whole run returns.
    pub output: OutputRef,
    /// Default dispatch policy for every node that omits its own
    /// `agent.functions` — the run-wide reach inherited by un-narrowed nodes.
    /// Same shape as `agent.functions` (a bare allow-list array, a single
    /// string, or a `{ allow, deny }` object). Omit and un-narrowed nodes get
    /// `["*"]` (everything), so by default a node can do anything the main agent
    /// could. Set this to mirror a narrower main-agent policy run-wide (e.g.
    /// `{ "allow": ["*"], "deny": ["approval::*","configuration::*"] }`), then
    /// narrow individual nodes further with their own `agent.functions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_functions: Option<Value>,
    /// Optional metadata about this workflow (name, description, tags, etc.).
    /// Used by the UI for display and categorization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<WorkflowMetadata>,
}

fn default_def_version() -> u32 {
    1
}

/// Workflow metadata for UI display and categorization.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    /// Worker that created this workflow (e.g. "nvent-python-12345").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_worker: Option<String>,
    /// User-friendly workflow name (e.g. "AI Content Pipeline").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional description of what this workflow does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional lifecycle hooks triggered by the workflow engine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hooks: Option<WorkflowLifecycleHooks>,
    /// Tags for categorization and filtering.
    #[serde(default)]
    pub tags: Vec<String>,
}

/// Optional hook function ids for workflow lifecycle events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WorkflowLifecycleHookTarget {
    #[serde(alias = "functionId")]
    pub function: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<BTreeMap<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum WorkflowLifecycleHookSpec {
    FunctionId(String),
    Target(WorkflowLifecycleHookTarget),
}

impl WorkflowLifecycleHookSpec {
    pub fn function_id(&self) -> &str {
        match self {
            Self::FunctionId(function_id) => function_id.as_str(),
            Self::Target(target) => target.function.as_str(),
        }
    }

    pub fn static_input(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Self::FunctionId(_) => None,
            Self::Target(target) => target.input.as_ref(),
        }
    }
}

/// Optional hook function specs for workflow lifecycle events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowLifecycleHooks {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_start: Option<WorkflowLifecycleHookSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_end: Option<WorkflowLifecycleHookSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_error: Option<WorkflowLifecycleHookSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_delete: Option<WorkflowLifecycleHookSpec>,
}

/// Selects the node whose result becomes the run's `result`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OutputRef {
    /// `"node:<id>"` (a bare `<id>` is also accepted) of an existing node. If
    /// that node is a fanout group, the run's result is the array of its
    /// children's results, in order.
    pub from: String,
}

// ---------------------------------------------------------------------------
// Agent types (harness integration)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentDisplaySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum AgentProfileSpec {
    Name(String),
    Full {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "systemPrompt"
        )]
        system_prompt: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display: Option<AgentDisplaySpec>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentTaskSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<BTreeMap<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentImageInput {
    pub mime: String,
    pub data: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentInvocationSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    // Workflow references are resolved before validating the image array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub images: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentProfileSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<AgentTaskSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentFunctionPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deny: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expose: Option<AgentFunctionExposure>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum AgentFunctionExposure {
    Native,
    Tools,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentStreamSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentResponseSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_invalid: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "maxAttempts"
    )]
    pub max_attempts: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentConcurrencyGroup {
    pub key: Value,
    pub limit: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentRuntimeOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_error: Option<AgentErrorPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "concurrency_group")]
    pub concurrency_group: Option<AgentConcurrencyGroup>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxTurns")]
    pub max_turns: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "timeoutMs")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub functions: Option<AgentFunctionPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skills: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "systemPrompt"
    )]
    pub system_prompt: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "systemPromptStrategy"
    )]
    pub system_prompt_strategy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<AgentStreamSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<AgentResponseSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<NodeResultSpec>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum AgentErrorPolicy {
    Fail,
    ReturnError,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum AgentTaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentTaskRecord {
    pub task_id: String,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_uid: String,
    pub workflow_session_id: String,
    pub agent_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_stream_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    pub status: AgentTaskStatus,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub options_hash: String,
    pub stream_name: String,
    pub stream_scope_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<AgentResponseSpec>,
    #[serde(default)]
    pub response_attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentResultTrace {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentResultStream {
    pub session_id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentResult {
    pub status: AgentTaskStatus,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<AgentResultTrace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<AgentResultStream>,
}

/// Reverse-link from a child workflow run back to the parent node that
/// started it via `ctx.callWorkflow(...)`. The `notify` callback fired on
/// child termination only carries `{run_id, status, result, result_error}` —
/// this record is how `nworkflow::child-completed` finds which parent run and
/// node to reconcile.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ChildWorkflowLinkRecord {
    pub child_run_id: String,
    pub parent_run_id: String,
    pub parent_node_uid: String,
    #[serde(default)]
    pub attempt: u32,
    pub created_at: i64,
}

/// Declarative child-workflow specification when this node starts another
/// workflow run (via `ctx.callWorkflow(...)`) and awaits its terminal result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChildWorkflowSpec {
    /// Registered function id of the target workflow (may equal the running
    /// workflow's own id for self-recursion).
    pub workflow: String,
}

/// One agent in the DAG, plus its wiring (inputs, dependency edges, optional
/// fan-out).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NodeDef {
    /// User-facing node label for UI display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Function to execute for this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub function: Option<FunctionSpec>,
    /// Declarative agent specification when this node runs an agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentInvocationSpec>,
    /// Declarative agent runtime options when this node runs an agent.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "agentOptions"
    )]
    pub agent_options: Option<AgentRuntimeOptions>,
    /// Declarative child-workflow specification when this node runs a nested
    /// workflow run instead of a function or agent turn.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "childWorkflow"
    )]
    pub child_workflow: Option<ChildWorkflowSpec>,
    /// Durable sequential accumulator operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reduce: Option<ReduceSpec>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "reduceBody",
        alias = "reduce_body"
    )]
    pub reduce_body: Option<ReduceBodySpec>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "if")]
    pub if_spec: Option<IfSpec>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "ifBranch",
        alias = "if_branch"
    )]
    pub if_branch: Option<IfBranchSpec>,
    pub input: InputSpec,
    /// Prerequisite node ids. This node fires only once ALL of them are Done —
    /// this is the barrier / join. Empty means it can start immediately.
    #[serde(default)]
    pub depends_on: Vec<String>,
    /// When set, this node fans out: one child function runs per item of the
    /// referenced array. Omit for a normal single-run node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fanout: Option<FanoutSpec>,
    /// Optional per-node result policy. Defaults to `memory` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<NodeResultSpec>,
    /// Optional per-node input policy. Defaults to `memory` when omitted.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "inputPolicy"
    )]
    pub input_policy: Option<NodeInputSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReduceBodySpec {
    pub reduce: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct IfSpec {
    pub source: Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate: Option<IfPredicate>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum IfPredicate {
    Equals { left: Value, right: Value },
    NotEquals { left: Value, right: Value },
    Gt { left: Value, right: Value },
    Gte { left: Value, right: Value },
    Lt { left: Value, right: Value },
    Lte { left: Value, right: Value },
    And { args: Vec<IfPredicate> },
    Or { args: Vec<IfPredicate> },
    Not { arg: Box<IfPredicate> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct IfBranchSpec {
    #[serde(rename = "if")]
    pub if_node: String,
    pub path: IfBranchPath,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum IfBranchPath {
    Then,
    Else,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IfState {
    Pending,
    Done,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct IfCheckpoint {
    pub state: IfState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected: Option<IfBranchPath>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReduceSpec {
    /// Runtime array path, for example `node:load-items.result.items`.
    pub over: String,
    /// V1 intentionally supports only strict sequential reduction.
    pub mode: ReduceMode,
    /// Initial accumulator value.
    pub initial: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_return_type: Option<NodeResultReturnType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accumulator_return_type: Option<NodeResultReturnType>,
    /// Static body node ids compiled for one reduce iteration.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub body: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum ReduceMode {
    Sequential,
}

impl NodeDef {
    pub fn effective_function(&self) -> FunctionSpec {
        if let Some(f) = &self.function {
            f.clone()
        } else if self.agent.is_some() {
            FunctionSpec {
                id: "harness::spawn".to_string(),
                timeout_ms: None,
                queue: None,
                engine_retry: None,
                runtime: Some(FunctionRuntime::Unknown),
            }
        } else if self.child_workflow.is_some() {
            FunctionSpec {
                id: "nworkflow::child-start".to_string(),
                timeout_ms: None,
                queue: None,
                engine_retry: None,
                runtime: Some(FunctionRuntime::Unknown),
            }
        } else {
            FunctionSpec {
                id: "".to_string(),
                timeout_ms: None,
                queue: None,
                engine_retry: None,
                runtime: None,
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EngineRetrySpec {
    /// Maximum workflow-engine retries for this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FunctionSpec {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Optional named queue for workflow dispatch. Defaults to "default" when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    /// Optional workflow-engine retry policy for this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_retry: Option<EngineRetrySpec>,
    /// Runtime environment (nodejs, python, rust, unknown). Used by UI to
    /// display runtime-specific info and badges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<FunctionRuntime>,
}

/// Where a node's input value comes from. Either a single source, or — for a
/// join/synthesis node that must read MORE THAN ONE dependency — an array of
/// `"node:<id>"` references that are gathered into one keyed object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum InputFrom {
    /// A single source:
    /// - `"run_input"` / `"workflow.input"` — the run's top-level `input`.
    /// - `"node:<id>"` — that dependency's JSON result.
    /// - `"fanout_item"` — on a fanout child, its single array element.
    One(String),
    /// Several `"node:<id>"` sources joined into one object: each entry becomes a
    /// field keyed by its node id (e.g. `["node:write","node:reviews"]` →
    /// `{ "write": <write result>, "reviews": <reviews result> }`). A fanout dep
    /// resolves to its array of child results. Every entry MUST be a `"node:<id>"`
    /// reference and MUST appear in the node's `depends_on`.
    Many(Vec<String>),
}

impl InputFrom {
    /// True iff this is the single literal source `lit` (e.g. `"fanout_item"`).
    pub fn is_literal(&self, lit: &str) -> bool {
        matches!(self, InputFrom::One(s) if s == lit)
    }

    /// All source strings, whether one or many — for uniform validation.
    pub fn sources(&self) -> &[String] {
        match self {
            InputFrom::One(s) => std::slice::from_ref(s),
            InputFrom::Many(v) => v.as_slice(),
        }
    }
}

impl From<&str> for InputFrom {
    fn from(s: &str) -> Self {
        InputFrom::One(s.to_string())
    }
}

/// What a node receives as its opening message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InputSpec {
    /// Source of the input value — a single source or, for a join node, an array
    /// of `"node:<id>"` references gathered into a keyed object. See `InputFrom`.
    pub from: InputFrom,
    /// Optional text prepended to the (JSON-serialized) input as the opening
    /// message — use it to instruct the agent what to do with the input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// Optional structured payload template emitted by defineWorkflow when input
    /// uses dynamic field refs (e.g. previous_step.value.foo). The worker
    /// resolves these refs at dispatch time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
}

/// Per-item parallelism: expand a node into one child per element of an array.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FanoutSpec {
    /// `"node:<dep_id>.<path.to.array>"` — points at an array inside a
    /// dependency's JSON result (the dep must declare JSON output). The fanout
    /// path must name a field the dependency's `agent.output` schema actually
    /// declares and emits, otherwise the run fails at expansion time with a
    /// message naming what the dep DID produce. One child runs per element, each
    /// reading its element via `input.from = "fanout_item"`. The group's result
    /// is the array of child results, in order.
    pub over: String,
    /// Fanout execution mode.
    /// - `parallel` (default): all items can run concurrently.
    /// - `sequential`: process one item at a time in index order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<FanoutMode>,
    /// Maximum number of pending/running items concurrently released when
    /// `mode` is `batch`. Ignored for other modes.
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "batchSize")]
    pub batch_size: Option<usize>,
    /// Fanout item transport/storage policy.
    /// - `memory` (default): keep fanout items in process memory only.
    /// - `store`: persist fanout items in internal state store.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "itemReturnType"
    )]
    pub item_return_type: Option<NodeInputReturnType>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FanoutMode {
    Parallel,
    Sequential,
    Batch,
}

/// Caller-supplied completion callback. When a run reaches a terminal state the
/// worker triggers `function_id` once with `{run_id, status, result,
/// result_error}` so the caller is pushed the outcome instead of polling
/// `nworkflow::status`. Delivery is durable (enqueued) and at-least-once — the
/// handler must dedup on `run_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NotifySpec {
    /// Function id to trigger on terminal state, e.g. `"myworker::wf-done"`.
    pub function_id: String,
    /// Queue for durable delivery; defaults to `"default"` when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
}

// ---------------------------------------------------------------------------
// Run record types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct QueueReceiptRecord {
    pub id: String,
    pub run_id: String,
    pub node_uid: String,
    pub function_id: String,
    pub queue: String,
    pub receipt_id: String,
    pub attempt: u32,
    pub ts_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema, Default)]
pub struct WorkflowVarDelta {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub set: BTreeMap<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unset: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowVarVersionRecord {
    pub version: u64,
    pub ts_unix_ms: i64,
    pub delta: WorkflowVarDelta,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_value: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowVarRecord {
    pub key: String,
    pub version: u64,
    pub updated_at: i64,
    pub value: Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versions: Vec<WorkflowVarVersionRecord>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReduceState {
    Pending,
    Running,
    Done,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReduceCheckpoint {
    pub next_index: usize,
    pub total_items: usize,
    pub accumulator: Value,
    pub state: ReduceState,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_body_uids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowRunRecord {
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_trace_id: Option<String>,
    /// Workflow state scope identifier used by runtime helpers and cleanup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_scope_id: Option<String>,
    /// iii stream group identifier used by runtime helpers and cleanup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_scope_id: Option<String>,
    /// Harness child session shared by all agent turns in this run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_session_id: Option<String>,
    /// Monotonic dequeue guard
    pub step: u64,
    pub status: RunStatus,
    /// Observed by tick → finalize Cancelled
    #[serde(default)]
    pub abort: bool,
    /// Logical reference to the frozen workflow definition.
    pub def_ref: String,
    /// Logical reference to the run input blob stored in internal workflow state.
    pub input_ref: String,
    /// Logical reference to run-scoped workflow variables stored in internal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vars_ref: Option<String>,
    /// Registry of user-defined state keys for this run.
    /// Keys are hex-encoded for stable map-key storage.
    #[serde(default)]
    pub state_keys_map: BTreeMap<String, bool>,
    /// Registry of stream IDs used by this run.
    #[serde(default)]
    pub stream_ids: Vec<String>,
    /// Queue enqueue receipts recorded for this run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queue_receipts: Vec<QueueReceiptRecord>,
    /// Keyed by node_uid
    #[serde(default)]
    pub nodes: BTreeMap<String, NodeCheckpoint>,
    /// node_id -> frozen fanout item count (payload lives in internal state store)
    #[serde(default)]
    pub fanout_src: BTreeMap<String, usize>,
    /// node_id -> next active item index for batch fanouts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fanout_active: BTreeMap<String, usize>,
    /// Node uids skipped because their conditional branch was not selected.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub skipped_nodes: BTreeSet<String>,
    /// Durable sequential reduce state keyed by the reduce node id.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reduce_checkpoints: BTreeMap<String, ReduceCheckpoint>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub if_checkpoints: BTreeMap<String, IfCheckpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_error: Option<String>,
    /// Caller-supplied completion callback (push instead of poll). See `NotifySpec`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<NotifySpec>,
    /// Session that started this run (the chat that called `nworkflow::start`).
    /// Stamped onto every node session's metadata as `parent_session_id` so the
    /// console nests workflow nodes under their orchestrator. `None` for a
    /// non-agent caller (no session to nest under).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller_session_id: Option<String>,
    /// Direct parent linkage for UI breadcrumbs and introspection when this
    /// run was started via `ctx.callWorkflow(...)`. `None` for a root run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<String>,
    /// The node_uid in `parent_run_id` that started this run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_node_uid: Option<String>,
    /// The top-most ancestor run_id in this call chain. `None` when this run
    /// IS the root (equivalent to `parent_run_id.is_none()`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_run_id: Option<String>,
    /// The root run's `stream_scope_id`, used as the mirror target for
    /// cross-run live stream bridging. Present iff `root_run_id` is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_stream_scope_id: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorkflowRunSummary {
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
    pub def_ref: String,
    pub status: RunStatus,
    pub step: u64,
    pub created_at: i64,
    pub updated_at: i64,
    pub workflow_trace_id: Option<String>,
    pub node_counts: NodeCounts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
pub struct NodeCounts {
    pub total: usize,
    pub finished: usize,
}

impl WorkflowRunSummary {
    pub fn sort_key(record: &WorkflowRunRecord) -> String {
        format!("{:020}:{}", record.created_at.max(0), record.run_id)
    }

    pub fn cursor(&self) -> String {
        format!("{:020}:{}", self.created_at.max(0), self.run_id)
    }

    pub fn from_record(record: &WorkflowRunRecord) -> Self {
        let itemized_bases: BTreeSet<&str> = record
            .nodes
            .keys()
            .filter_map(|uid| uid.split_once('#').map(|(base, _)| base))
            .collect();
        let effective_nodes = record.nodes.iter().filter(|(uid, _)| {
            !record.skipped_nodes.contains(*uid)
                && !(itemized_bases.contains(uid.as_str()) && !uid.contains('#'))
        });
        let mut total = 0;
        let mut finished = 0;
        for (_, node) in effective_nodes {
            total += 1;
            if matches!(
                node.state,
                NodeState::Done | NodeState::Failed | NodeState::Cancelled
            ) {
                finished += 1;
            }
        }
        Self {
            run_id: record.run_id.clone(),
            workflow_id: record.workflow_id.clone(),
            workflow_name: record.workflow_name.clone(),
            def_ref: record.def_ref.clone(),
            status: record.status,
            step: record.step,
            created_at: record.created_at,
            updated_at: record.updated_at,
            workflow_trace_id: record.workflow_trace_id.clone(),
            node_counts: NodeCounts { total, finished },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct NodeCheckpoint {
    pub state: NodeState,
    /// Optional runtime session id for harness-backed node execution.
    /// Function/queue-backed nodes can keep this `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// The turn we fired; reconcile MUST match this
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Logical reference to a stored node result for this checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_ref: Option<String>,
    /// Set when a 'completed' turn carried result_error
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_error: Option<String>,
    /// Set when this node started a child workflow run; the run_id of that
    /// child run, present for the whole node lifetime (Running through
    /// terminal). Absent for function/agent/queue-backed nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_timeout_ms: Option<u64>,
    #[serde(default)]
    pub retries: u32,
    /// Timestamp when this node completed execution (Done/Failed state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<i64>,
    /// Name of the worker that executed this node (e.g. "nvent-nodejs-12345").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_name: Option<String>,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    /// The whole point of the doc comments on the definition types: `engine::
    /// functions::info` must serve a self-documenting WorkflowDef schema so an
    /// agent can author a run from the LIVE engine without loading any skill.
    /// schemars surfaces `///` doc comments as `description`; this asserts the
    /// load-bearing semantics survive into the generated schema.
    #[test]
    fn workflow_def_schema_is_self_documenting() {
        let schema = schemars::schema_for!(WorkflowDef);
        let blob = serde_json::to_string(&schema)
            .expect("serialize schema")
            .to_lowercase();
        for needle in [
            "run_input", // InputSpec.from sources
            "fanout_item",
            "node:<id>",
            "barrier",                           // depends_on join semantics
            "crash-resumable",                   // WorkflowDef top-level behavior
            "must not contain",                  // node-id constraint
            "fanout path must name a field",     // FanoutSpec.over: dep schema must declare+emit it
            "function to execute for this node", // function-based node execution contract
            "runtime environment",               // runtime metadata exposed for functions
        ] {
            assert!(
                blob.contains(needle),
                "WorkflowDef schema is missing the semantic doc fragment {:?} — the live \
                 engine would no longer be self-describing for that rule",
                needle
            );
        }
    }

    #[test]
    fn run_status_is_terminal() {
        assert!(RunStatus::Completed.is_terminal());
        assert!(RunStatus::Failed.is_terminal());
        assert!(RunStatus::Cancelled.is_terminal());
        assert!(!RunStatus::Running.is_terminal());
        assert!(!RunStatus::AwaitingNodes.is_terminal());
    }

    #[test]
    fn agent_function_policy_accepts_native_exposure_and_empty_allowlist() {
        let policy: AgentFunctionPolicy = serde_json::from_value(json!({
            "allow": [],
            "expose": "native"
        }))
        .expect("valid function policy");

        assert_eq!(policy.allow, Some(Vec::new()));
        assert_eq!(policy.expose, Some(AgentFunctionExposure::Native));
        assert_eq!(
            serde_json::to_value(policy).expect("serialize function policy"),
            json!({ "allow": [], "expose": "native" })
        );
    }

    #[test]
    fn agent_function_policy_accepts_tools_exposure_and_rejects_unknown_mode() {
        let policy: AgentFunctionPolicy = serde_json::from_value(json!({
            "expose": "tools"
        }))
        .expect("valid tools exposure");
        assert_eq!(policy.expose, Some(AgentFunctionExposure::Tools));

        assert!(serde_json::from_value::<AgentFunctionPolicy>(json!({
            "expose": "unknown"
        }))
        .is_err());
    }

    #[test]
    fn run_summary_excludes_node_payloads() {
        let record = WorkflowRunRecord {
            run_id: "run_summary".into(),
            workflow_id: None,
            workflow_name: Some("wf".into()),
            workflow_trace_id: None,
            state_scope_id: None,
            stream_scope_id: None,
            agent_session_id: None,
            step: 3,
            status: RunStatus::AwaitingNodes,
            abort: false,
            def_ref: "def".into(),
            input_ref: "input".into(),
            vars_ref: None,
            state_keys_map: BTreeMap::new(),
            stream_ids: Vec::new(),
            queue_receipts: Vec::new(),
            nodes: BTreeMap::from([(
                "node".into(),
                NodeCheckpoint {
                    state: NodeState::Done,
                    session_id: None,
                    turn_id: None,
                    result_ref: Some("large-result".into()),
                    result_error: None,
                    child_run_id: None,
                    pending_at: None,
                    pending_timeout_ms: None,
                    retries: 0,
                    completed_at: Some(1),
                    worker_name: None,
                },
            )]),
            fanout_src: BTreeMap::new(),
            fanout_active: BTreeMap::new(),
            skipped_nodes: BTreeSet::new(),
            reduce_checkpoints: BTreeMap::new(),
            if_checkpoints: BTreeMap::new(),
            result_ref: Some("run-result".into()),
            result_error: Some("large error detail".repeat(100)),
            notify: None,
            caller_session_id: None,
            parent_run_id: None,
            parent_node_uid: None,
            root_run_id: None,
            root_stream_scope_id: None,
            created_at: 1,
            updated_at: 2,
        };

        let summary = WorkflowRunSummary::from_record(&record);
        let json = serde_json::to_value(summary).unwrap();
        assert_eq!(json["node_counts"]["total"], 1);
        assert!(json.get("nodes").is_none());
        assert!(json.get("result").is_none());
        assert!(json.get("result_error").is_none());
    }

    #[test]
    fn run_summary_cursor_is_stable_and_orders_equal_timestamps_by_id() {
        let mut first = fresh_minimal_run_record();
        first.run_id = "run_a".into();
        first.created_at = 42;
        let mut second = first.clone();
        second.run_id = "run_b".into();

        let first_summary = WorkflowRunSummary::from_record(&first);
        let second_summary = WorkflowRunSummary::from_record(&second);
        assert_eq!(first_summary.cursor(), "00000000000000000042:run_a");
        assert!(second_summary.cursor() > first_summary.cursor());
        assert_eq!(
            WorkflowRunSummary::sort_key(&second),
            second_summary.cursor()
        );
    }

    #[test]
    fn reduce_checkpoint_round_trips_resume_state() {
        let checkpoint = ReduceCheckpoint {
            next_index: 2,
            total_items: 5,
            accumulator: serde_json::json!({ "sum": 3 }),
            state: ReduceState::Running,
            active_body_uids: vec!["reduce@2:add-item".to_string()],
            error: None,
        };

        let encoded = serde_json::to_string(&checkpoint).expect("serialize");
        let decoded: ReduceCheckpoint = serde_json::from_str(&encoded).expect("deserialize");

        assert_eq!(checkpoint, decoded);
    }

    #[test]
    fn record_round_trips_through_json() {
        let record = WorkflowRunRecord {
            run_id: "run_abc123".to_string(),
            workflow_id: None,
            workflow_name: Some("demo".to_string()),
            workflow_trace_id: Some("trace_abc123".to_string()),
            state_scope_id: Some("run_abc123".to_string()),
            stream_scope_id: Some("run_abc123".to_string()),
            agent_session_id: Some("s_agent_abc123".to_string()),
            step: 3,
            status: RunStatus::AwaitingNodes,
            abort: false,
            def_ref: "run_abc123".to_string(),
            input_ref: "run_abc123".to_string(),
            vars_ref: Some("run_abc123".to_string()),
            state_keys_map: BTreeMap::new(),
            stream_ids: Vec::new(),
            queue_receipts: Vec::new(),
            nodes: {
                let mut m = BTreeMap::new();
                m.insert(
                    "plan".to_string(),
                    NodeCheckpoint {
                        state: NodeState::Done,
                        session_id: Some("wf_run_abc123_plan".to_string()),
                        turn_id: Some("turn_xyz".to_string()),
                        result_ref: Some("run_abc123/plan".to_string()),
                        result_error: None,
                        child_run_id: None,
                        pending_at: None,
                        pending_timeout_ms: None,
                        retries: 0,
                        completed_at: None,
                        worker_name: None,
                    },
                );
                m
            },
            fanout_src: BTreeMap::new(),
            fanout_active: BTreeMap::new(),
            skipped_nodes: BTreeSet::new(),
            reduce_checkpoints: BTreeMap::new(),
            if_checkpoints: BTreeMap::new(),
            result_ref: None,
            result_error: None,
            notify: None,
            caller_session_id: None,
            parent_run_id: None,
            parent_node_uid: None,
            root_run_id: None,
            root_stream_scope_id: None,
            created_at: 1_700_000_000,
            updated_at: 1_700_000_001,
        };

        let json_str = serde_json::to_string(&record).expect("serialize");
        let decoded: WorkflowRunRecord = serde_json::from_str(&json_str).expect("deserialize");
        assert_eq!(record, decoded);
    }

    #[test]
    fn defaults_fill_in_for_a_minimal_record() {
        let v: Value = json!({
            "run_id": "run_min",
            "state_scope_id": "run_min",
            "stream_scope_id": "run_min",
            "step": 0,
            "status": "running",
            "def_ref": "run_min",
            "input_ref": "run_min",
            "created_at": 1_700_000_000_i64,
            "updated_at": 1_700_000_000_i64
        });

        let record: WorkflowRunRecord = serde_json::from_value(v).expect("deserialize minimal");

        assert!(!record.abort, "abort should default to false");
        assert!(record.nodes.is_empty(), "nodes should default to empty");
        assert!(
            record.fanout_src.is_empty(),
            "fanout_src should default to empty"
        );
        assert!(
            record.result_ref.is_none(),
            "result_ref should default to None"
        );
        assert!(
            record.result_error.is_none(),
            "result_error should default to None"
        );
    }

    #[test]
    fn run_status_serializes_snake_case() {
        let awaiting = serde_json::to_value(RunStatus::AwaitingNodes).expect("serialize");
        assert_eq!(awaiting, json!("awaiting_nodes"));

        let done = serde_json::to_value(NodeState::Done).expect("serialize");
        assert_eq!(done, json!("done"));
    }

    #[test]
    fn workflow_run_record_stream_ids_rejects_legacy_map_shape() {
        let value = json!({
            "run_id": "r_1",
            "step": 0,
            "status": "running",
            "def_ref": "r_1",
            "input_ref": "r_1",
            "nodes": {},
            "fanout_src": {},
            "stream_ids": {
                "workflow": true,
                "pipeline": true,
                "debug": false
            },
            "created_at": 1,
            "updated_at": 1
        });

        let result: Result<WorkflowRunRecord, _> = serde_json::from_value(value);
        assert!(
            result.is_err(),
            "legacy map stream_ids shape must be rejected"
        );
    }

    #[test]
    fn workflow_run_record_stream_ids_rejects_wrapped_array_shape() {
        let value = json!({
            "run_id": "r_2",
            "step": 0,
            "status": "running",
            "def_ref": "r_2",
            "input_ref": "r_2",
            "nodes": {},
            "fanout_src": {},
            "stream_ids": {
                "values": ["workflow", "timeline"]
            },
            "created_at": 1,
            "updated_at": 1
        });

        let result: Result<WorkflowRunRecord, _> = serde_json::from_value(value);
        assert!(
            result.is_err(),
            "wrapped object stream_ids shape must be rejected"
        );
    }

    #[test]
    fn workflow_run_record_fanout_src_rejects_legacy_map_shape() {
        let value = json!({
            "run_id": "r_3",
            "step": 0,
            "status": "running",
            "def_ref": "r_3",
            "input_ref": "r_3",
            "nodes": {},
            "stream_ids": [],
            "fanout_src": {
                "classify": {
                    "0": { "id": "a" },
                    "1": { "id": "b" }
                }
            },
            "created_at": 1,
            "updated_at": 1
        });

        let result: Result<WorkflowRunRecord, _> = serde_json::from_value(value);
        assert!(
            result.is_err(),
            "legacy map fanout_src shape must be rejected"
        );
    }

    #[test]
    fn child_workflow_link_record_round_trips_through_json() {
        let link = ChildWorkflowLinkRecord {
            child_run_id: "r_child".to_string(),
            parent_run_id: "r_parent".to_string(),
            parent_node_uid: "invoice".to_string(),
            attempt: 0,
            created_at: 1_700_000_000,
        };

        let json_str = serde_json::to_string(&link).expect("serialize");
        let decoded: ChildWorkflowLinkRecord =
            serde_json::from_str(&json_str).expect("deserialize");
        assert_eq!(link, decoded);
    }

    #[test]
    fn child_workflow_link_record_requires_all_fields() {
        let value = json!({
            "child_run_id": "r_child",
            "parent_run_id": "r_parent"
        });

        let result: Result<ChildWorkflowLinkRecord, _> = serde_json::from_value(value);
        assert!(
            result.is_err(),
            "parent_node_uid and created_at must be required, not defaulted"
        );
    }

    #[test]
    fn effective_function_dispatches_child_start_for_child_workflow_node() {
        let node = NodeDef {
            label: None,
            function: None,
            agent: None,
            agent_options: None,
            child_workflow: Some(ChildWorkflowSpec {
                workflow: "billing::generate-invoice".to_string(),
            }),
            reduce: None,
            reduce_body: None,
            if_spec: None,
            if_branch: None,
            input: InputSpec {
                from: "run_input".into(),
                template: None,
                value: None,
            },
            depends_on: vec![],
            fanout: None,
            result: None,
            input_policy: None,
        };

        assert_eq!(node.effective_function().id, "nworkflow::child-start");
    }

    #[test]
    fn effective_function_prefers_explicit_function_over_child_workflow() {
        let node = NodeDef {
            label: None,
            function: Some(FunctionSpec {
                id: "explicit::fn".to_string(),
                timeout_ms: None,
                queue: None,
                engine_retry: None,
                runtime: None,
            }),
            agent: None,
            agent_options: None,
            child_workflow: Some(ChildWorkflowSpec {
                workflow: "billing::generate-invoice".to_string(),
            }),
            reduce: None,
            reduce_body: None,
            if_spec: None,
            if_branch: None,
            input: InputSpec {
                from: "run_input".into(),
                template: None,
                value: None,
            },
            depends_on: vec![],
            fanout: None,
            result: None,
            input_policy: None,
        };

        assert_eq!(node.effective_function().id, "explicit::fn");
    }

    #[test]
    fn node_def_serializes_child_workflow_as_camel_case() {
        let node = NodeDef {
            label: None,
            function: None,
            agent: None,
            agent_options: None,
            child_workflow: Some(ChildWorkflowSpec {
                workflow: "billing::generate-invoice".to_string(),
            }),
            reduce: None,
            reduce_body: None,
            if_spec: None,
            if_branch: None,
            input: InputSpec {
                from: "run_input".into(),
                template: None,
                value: None,
            },
            depends_on: vec![],
            fanout: None,
            result: None,
            input_policy: None,
        };

        let value = serde_json::to_value(&node).expect("serialize");
        assert_eq!(
            value["childWorkflow"]["workflow"],
            "billing::generate-invoice"
        );
        assert!(value.get("child_workflow").is_none());

        let decoded: NodeDef = serde_json::from_value(value).expect("deserialize");
        assert_eq!(decoded, node);
    }

    #[test]
    fn workflow_run_record_round_trips_parent_and_root_linkage() {
        let mut record = fresh_minimal_run_record();
        record.parent_run_id = Some("r_parent".to_string());
        record.parent_node_uid = Some("invoice".to_string());
        record.root_run_id = Some("r_root".to_string());
        record.root_stream_scope_id = Some("r_root".to_string());

        let value = serde_json::to_value(&record).expect("serialize");
        assert_eq!(value["parent_run_id"], "r_parent");
        assert_eq!(value["parent_node_uid"], "invoice");
        assert_eq!(value["root_run_id"], "r_root");
        assert_eq!(value["root_stream_scope_id"], "r_root");

        let decoded: WorkflowRunRecord = serde_json::from_value(value).expect("deserialize");
        assert_eq!(decoded, record);
    }

    fn fresh_minimal_run_record() -> WorkflowRunRecord {
        WorkflowRunRecord {
            run_id: "r_1".to_string(),
            workflow_id: None,
            workflow_name: None,
            workflow_trace_id: None,
            state_scope_id: None,
            stream_scope_id: None,
            agent_session_id: None,
            step: 0,
            status: RunStatus::Running,
            abort: false,
            def_ref: "r_1".to_string(),
            input_ref: "r_1".to_string(),
            vars_ref: None,
            state_keys_map: BTreeMap::new(),
            stream_ids: Vec::new(),
            queue_receipts: Vec::new(),
            nodes: BTreeMap::new(),
            fanout_src: BTreeMap::new(),
            fanout_active: BTreeMap::new(),
            skipped_nodes: BTreeSet::new(),
            reduce_checkpoints: BTreeMap::new(),
            if_checkpoints: BTreeMap::new(),
            result_ref: None,
            result_error: None,
            notify: None,
            caller_session_id: None,
            parent_run_id: None,
            parent_node_uid: None,
            root_run_id: None,
            root_stream_scope_id: None,
            created_at: 0,
            updated_at: 0,
        }
    }
}
