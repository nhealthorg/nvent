import { useIii, useRuntimeConfig } from '#imports'
import { toJSONSchema } from 'zod'
import type { TriggerConfig } from './defineFunction'
import type { WorkflowRunRecord } from './workflow-types'
import { filterLocalWorkflowRefs } from './workflow/dependencies'
import { normalizeWorkflowInput } from './workflow/input-spec'
import { serializeWorkflowDefinitionOrThrow, summarizeWorkflowDefinitionShape } from './workflow/definition-serialization'

/**
 * Lazy-loaded registry cache to avoid circular dependencies.
 * Registry is loaded on first access.
 */
let registryCache: any = null

async function getRegistry() {
  if (!registryCache) {
    try {
      // Dynamically import registry to avoid build-time issues
      const mod = await import('#nvent/iii-registry')
      registryCache = mod.default || mod.registry
    }
    catch (e) {
      console.warn('[nvent/workflow] Failed to load function registry:', e)
      registryCache = { functions: [] }
    }
  }
  return registryCache
}

/**
 * Get runtime from function registry.
 * Falls back to heuristics if registry is not available.
 */
async function getFunctionExecutionConfig(functionId: string): Promise<{
  label?: string
  runtime: 'nodejs' | 'python' | 'rust' | 'unknown'
  queue?: string
  engine_retry?: { max_attempts?: number }
}> {
  try {
    const registry = await getRegistry()

    if (registry?.functions) {
      const fn = registry.functions.find((f: any) => f.id === functionId)
      if (fn) {
        const queue = typeof fn.workflow === 'object' && typeof fn.workflow.queue === 'string'
          ? fn.workflow.queue
          : undefined
        return {
          label: typeof fn.label === 'string' ? fn.label : undefined,
          runtime: fn.runtime || 'unknown',
          queue,
          engine_retry: typeof fn.workflow === 'object' && fn.workflow.engine_retry
            ? fn.workflow.engine_retry
            : undefined,
        }
      }
    }
  }
  catch (e) {
    // Registry not available, fall back to heuristics
  }

  return { runtime: 'unknown' }
}

function normalizeInput(input: any, deps: string[]): { from: string | string[], template?: string, value?: unknown } {
  return normalizeWorkflowInput(input, deps, isWorkflowValueRef)
}

/**
 * Extracts a plain JSON Schema object from a schema library instance (e.g. Zod v4).
 * @internal
 */
function extractJsonSchema(schema: unknown): Record<string, unknown> | undefined {
  if (!schema || typeof schema !== 'object') return undefined
  const s = schema as Record<string, any>
  if (typeof s.parse !== 'function') return s // raw JSON Schema
  try {
    return toJSONSchema(schema as any) as Record<string, unknown>
  }
  catch {
    // Keep compatibility with schema libraries that expose their own converter.
  }
  if (typeof s.toJsonSchema === 'function') return s.toJsonSchema()
  return undefined
}

export interface AgentImageInput {
  mime: 'image/jpeg' | 'image/png'
  data: string
}

export interface AgentInvocationSpec {
  prompt?: string
  input?: unknown
  images?: AgentImageInput[]
  message?: string
  agent?: string | {
    id?: string
    profile?: string
    model?: string
    systemPrompt?: string
    display?: {
      name?: string
      icon?: 'agent' | 'code' | 'search' | 'terminal' | 'database' | 'test' | 'review' | 'docs' | 'design'
      color?: 'neutral' | 'blue' | 'purple' | 'teal' | 'green' | 'amber' | 'rose'
    }
  }
  task?: {
    title?: string
    description?: string
    context?: Record<string, unknown>
  }
}

export interface AgentRuntimeOptions {
  onError?: 'fail' | 'return-error'
  concurrencyGroup?: {
    key: string | WorkflowValueRef
    limit: number | WorkflowValueRef
  }
  model?: string | WorkflowValueRef
  provider?: string | WorkflowValueRef
  folder?: string
  maxTurns?: number
  timeoutMs?: number
  functions?: {
    allow?: string[]
    deny?: string[]
    expose?: 'native' | 'tools'
  }
  skills?: string[]
  systemPrompt?: string
  systemPromptStrategy?: 'enrich' | 'override'
  stream?: {
    enabled?: boolean
  }
  response?: {
    format?: 'text' | 'json'
    schema?: unknown
    onInvalid?: 'error' | 'raw' | 'retry'
    maxAttempts?: number
  }
  result?: {
    returnType?: 'memory' | 'store'
    onMemoryFail?: 'store' | 'error'
  }
}

export interface AgentResult {
  status: 'completed' | 'failed' | 'cancelled'
  sessionId: string
  turnId?: string
  output?: unknown
  result?: unknown
  code?: string
  error?: string
  trace?: {
    runId?: string
    turnId?: string
    parentSessionId?: string
  }
  stream?: {
    sessionId: string
    name: string
  }
}

export interface AgentFailureResult {
  status: 'failed'
  code?: string
  error: string
}

export interface WorkflowContext {
  readonly agentConcurrencyGroups: true
  readonly agentImages: true

  /** Build serializable conditions for durable ctx.if branches. */
  cond: WorkflowConditionBuilder

  /** Create a reference to the workflow input, optionally at a nested path. */
  value: (path?: string) => WorkflowValueRef

  /**
   * Low-level node definition (full control over spec)
   */
  node: <T = any>(id: string, spec: {
    label?: string
    function?: string | {
      id: string
      runtime?: 'nodejs' | 'python' | 'rust' | 'unknown'
      queue?: string
      engine_retry?: { max_attempts?: number }
    }
    input?: any
    retry?: { max_attempts?: number }
    depends_on?: string[]
    fanout?: string | { over: string, mode?: 'parallel' | 'sequential' | 'batch', batchSize?: number, itemReturnType?: 'memory' | 'store' }
    result?: {
      returnType?: 'memory' | 'store' | 'stream'
      streamChunkSize?: number
      onMemoryFail?: 'store' | 'error'
    }
    inputPolicy?: {
      returnType?: 'memory' | 'store'
      onMemoryFail?: 'store' | 'error'
    }
    agent?: any
    agentOptions?: any
    childWorkflow?: { workflow: string }
    if?: {
      source: string | boolean
      path?: string[]
      predicate?: Record<string, unknown>
    }
    if_branch?: { if: string, path: 'then' | 'else' }
    reduce?: {
      over: string
      mode: 'sequential'
      initial: unknown
      itemReturnType?: 'memory' | 'store'
      accumulatorReturnType?: 'memory' | 'store'
      body?: string[]
    }
    reduce_body?: { reduce: string }
    executor?: any
  }) => Promise<T>

  /**
   * Run an agent task using the iii harness loop.
   *
   * @param spec - Agent invocation specification (prompt, input, agent profile/display, task title)
   * @param options - Agent runtime options (model/provider, folder, functions allow/deny, skills, limits)
   *
   * @example
   * const result = await ctx.agent({
   *   prompt: 'Summarize the report concisely.',
   *   input: processedData,
   *   agent: 'worker-builder'
   * }, {
   *   model: 'claude-sonnet-4',
   *   folder: '/workspace/project'
   * })
   */
  agent: <T = AgentResult>(spec: AgentInvocationSpec, options?: AgentRuntimeOptions) => Promise<T>

  /**
   * High-level helper: call a function with automatic input mapping.
   *
   * Optional last argument can override function execution config per node:
   * `{ queue, runtime, engine_retry }` (or `{ retry }` shorthand).
   * These call/node-level values override defaults from defineFunction({ workflow }).
   *
   * @param nodeIdOrFunctionId - If only one arg, used as both node ID and function ID
   * @param functionIdOrInput - Function ID if 2 args, or input if 1 arg
   * @param input - Input data (optional, defaults to previous node or run_input)
   *
   * @example
   * // Simple call with auto-generated node ID
   * await ctx.call('process-text', input)
   *
   * // Call with explicit node ID
   * await ctx.call('step1', 'process-text', input)
   *
   * // Call referencing previous node
   * const result1 = await ctx.call('process', input)
   * const result2 = await ctx.call('analyze', result1)
   */
  call: WorkflowCall

  /**
   * Start a child workflow run and await its terminal result. The node stays
   * `Running` until the child run completes; the child gets its own
   * `run_id`, state scope and stream — no state is shared with the parent.
   *
   * @example
   * // Auto-generated node ID from the target workflow's function id
   * const invoice = await ctx.callWorkflow('billing::generate-invoice', input)
   *
   * // Explicit node ID
   * const shipped = await ctx.callWorkflow('ship', 'logistics::dispatch-order', invoice)
   */
  callWorkflow: WorkflowCallWorkflow

  /**
   * Persist a workflow-scoped variable and return its current value reference.
   * The value can include dynamic refs (e.g. previous-step fields).
   */
  var: <T = any>(key: string, value: any, options?: { label?: string }) => Promise<T>

  /**
   * Loop over a runtime array source and execute one or more calls per item.
   *
   * The array source may come from a previous node (dynamic at runtime).
   * Inside the callback, `loop.item` represents the current item value.
   *
   * @example
   * const items = await ctx.call('load-items', input)
   *
   * await ctx.loop(items, async loop => {
   *   const prepared = await loop.call('prepare-item', loop.item)
   *   return loop.call('process-item', prepared)
   * })
   */
  loop: <T = any>(items: any, fn: (ctx: WorkflowLoopContext) => T | Promise<T>, options?: WorkflowLoopOptions) => Promise<T>

  /**
   * Compile a durable, strictly sequential accumulator operation.
   */
  reduce: <TItem = any, TAccumulator = any>(
    items: any,
    initial: TAccumulator,
    fn: (accumulator: TAccumulator, item: TItem, iteration: WorkflowReduceContext) => TAccumulator | Promise<TAccumulator>,
    options?: WorkflowReduceOptions,
  ) => Promise<TAccumulator>

  /** Compile a durable truthiness branch with an optional else path. */
  if: <T = any>(
    condition: WorkflowValueRef | WorkflowCondition | boolean,
    thenFn: (ctx: WorkflowContext) => T | Promise<T>,
    elseFn?: (ctx: WorkflowContext) => T | Promise<T>,
  ) => Promise<T>

  /**
   * Declare one logical parallel branch that can contain sequential steps.
   * Use with ctx.all to run several branches concurrently in the DAG.
   *
   * @example
   * await ctx.all(c => [
   *   c.branch(async b => {
   *     const a = await b.call('step-a', input)
   *     return b.call('step-b', a)
   *   }),
   *   c.branch(async b => {
   *     const x = await b.call('step-x', input)
   *     return b.call('step-y', x)
   *   }),
   * ] as const)
   */
  branch: <T = any>(fn: (ctx: WorkflowContext) => T | Promise<T>) => WorkflowParallelBranch<T>

  /**
   * Fanout helper: run a function for each item in an array.
   * @param nodeId - ID of the foreach node
   * @param items - Array of items to process
   * @param functionId - ID of the function to call for each item
   *
   * @example
   * await ctx.foreach('process-items', items, 'process-item')
   */
  foreach: <T = any>(nodeId: string, items: any, functionId: string) => Promise<T>

  /**
   * Run multiple tasks in parallel.
   *
   * @param tasks - Array of ctx.call or ctx.node promises
   *
   * @example
   * const [res1, res2] = await ctx.all(c => [
   *   c.call('task1', input),
   *   c.call('task2', input)
   * ])
   */
  all: <T extends readonly unknown[]>(fn: (ctx: WorkflowContext) => T | Promise<T>) => Promise<{ [K in keyof T]: T[K] extends Promise<infer R> ? R : T[K] }>
}

export interface WorkflowLoopContext extends WorkflowContext {
  /** Current loop item token (maps to fanout_item at runtime). */
  item: WorkflowLoopItemRef
}

export interface WorkflowReduceContext extends WorkflowContext {
  item: WorkflowLoopItemRef
  accumulator: WorkflowValueRef
  index: WorkflowValueRef
  /**
   * Declare a separately retryable function step in the current Reduce iteration.
   * The returned value is a durable Node reference and can be passed to another step.
   */
  step: WorkflowCall
}

export interface WorkflowConditionBuilder {
  eq: (left: WorkflowConditionOperand, right: WorkflowConditionOperand) => WorkflowCondition
  ne: (left: WorkflowConditionOperand, right: WorkflowConditionOperand) => WorkflowCondition
  gt: (left: WorkflowConditionOperand, right: WorkflowConditionOperand) => WorkflowCondition
  gte: (left: WorkflowConditionOperand, right: WorkflowConditionOperand) => WorkflowCondition
  lt: (left: WorkflowConditionOperand, right: WorkflowConditionOperand) => WorkflowCondition
  lte: (left: WorkflowConditionOperand, right: WorkflowConditionOperand) => WorkflowCondition
  and: (...conditions: WorkflowCondition[]) => WorkflowCondition
  or: (...conditions: WorkflowCondition[]) => WorkflowCondition
  not: (condition: WorkflowCondition) => WorkflowCondition
  prop: (value: WorkflowValueRef, ...path: string[]) => WorkflowValueRef
}

export type WorkflowHookInput = Record<string, unknown>

export type WorkflowHookEvent = 'on_start' | 'on_end' | 'on_error' | 'on_delete'

export interface WorkflowHookBasePayload {
  event: WorkflowHookEvent
  run_id: string
  status: WorkflowRunRecord['status']
  workflow_name?: string
}

export interface WorkflowOnStartHookPayload extends WorkflowHookBasePayload {
  event: 'on_start'
  created_at: number
}

export interface WorkflowOnTerminalHookPayload extends WorkflowHookBasePayload {
  event: 'on_end' | 'on_error'
  result?: unknown
  result_error?: string
  updated_at: number
}

export interface WorkflowOnDeleteHookPayload extends WorkflowHookBasePayload {
  event: 'on_delete'
  was_terminal: boolean
  result?: unknown
  result_error?: string
  deleted_at: number
}

export type WorkflowAnyHookPayload
  = | WorkflowOnStartHookPayload
    | WorkflowOnTerminalHookPayload
    | WorkflowOnDeleteHookPayload

export type WorkflowHookPayloadWithStaticInput<
  TStaticInput extends WorkflowHookInput,
  TPayload extends object,
> = Omit<TStaticInput, keyof TPayload> & TPayload

export type WorkflowOnStartHookInput<TStaticInput extends WorkflowHookInput = WorkflowHookInput>
  = WorkflowHookPayloadWithStaticInput<TStaticInput, WorkflowOnStartHookPayload>

export type WorkflowOnTerminalHookInput<TStaticInput extends WorkflowHookInput = WorkflowHookInput>
  = WorkflowHookPayloadWithStaticInput<TStaticInput, WorkflowOnTerminalHookPayload>

export type WorkflowOnDeleteHookInput<TStaticInput extends WorkflowHookInput = WorkflowHookInput>
  = WorkflowHookPayloadWithStaticInput<TStaticInput, WorkflowOnDeleteHookPayload>

export type WorkflowHookSpec<TInput extends WorkflowHookInput = WorkflowHookInput> = string | {
  function: string
  namespace?: string
  input?: TInput
}

export type WorkflowLoopMode = 'parallel' | 'sequential' | 'batch'

export interface WorkflowLoopOptions {
  /**
   * Loop execution mode:
   * - parallel (default): all items can run concurrently
   * - sequential: process one item at a time in index order
   */
  mode?: WorkflowLoopMode
  /**
   * Batch size used when mode is `batch`.
   * Defaults to 50 when omitted.
   */
  batchSize?: number
  /**
   * Per-item result storage policy for nodes declared inside this loop:
   * - memory (default): keep item results in worker memory only
   * - store: persist item results in internal workflow state
   */
  itemReturnType?: 'memory' | 'store'
  /**
   * Fanout item input transport/storage policy:
   * - memory (default): keep fanout input payloads in worker memory only
   * - store: persist fanout input payloads in internal workflow state
   */
  itemInputReturnType?: 'memory' | 'store'
}

export interface WorkflowReduceOptions {
  mode?: 'sequential'
  itemReturnType?: 'memory' | 'store'
  accumulatorReturnType?: 'memory' | 'store'
}

const WORKFLOW_BRANCH = Symbol('workflow.branch')
const WORKFLOW_LOOP_ITEM = Symbol('workflow.loop.item')
const WORKFLOW_VALUE_REF = Symbol('workflow.value.ref')
const WORKFLOW_IF_RESULT = Symbol('workflow.if.result')
/** Mirrors `child_workflow::CHILD_WORKFLOW_WRAPPER_KEY` in the workflow worker. */
const CHILD_WORKFLOW_WRAPPER_KEY = '_childWorkflow'

export type WorkflowParallelBranch<T = any> = {
  [WORKFLOW_BRANCH]: true
  run: (ctx: WorkflowContext) => T | Promise<T>
}

export type WorkflowLoopItemRef = {
  [WORKFLOW_LOOP_ITEM]: true
}

export type WorkflowValueRef = {
  [WORKFLOW_VALUE_REF]: true
  $ref: string
  $path?: string[]
  $source: 'node' | 'fanout_item' | 'run_input'
}

export type WorkflowConditionOperand = WorkflowValueRef | string | number | boolean | null

export type WorkflowCondition = {
  equals: [WorkflowConditionOperand, WorkflowConditionOperand]
} | {
  not_equals: [WorkflowConditionOperand, WorkflowConditionOperand]
} | {
  gt: [WorkflowConditionOperand, WorkflowConditionOperand]
} | {
  gte: [WorkflowConditionOperand, WorkflowConditionOperand]
} | {
  lt: [WorkflowConditionOperand, WorkflowConditionOperand]
} | {
  lte: [WorkflowConditionOperand, WorkflowConditionOperand]
} | {
  and: WorkflowCondition[]
} | {
  or: WorkflowCondition[]
} | {
  not: WorkflowCondition
}

function isWorkflowParallelBranch(value: unknown): value is WorkflowParallelBranch<any> {
  return Boolean(
    value
    && typeof value === 'object'
    && (value as any)[WORKFLOW_BRANCH] === true
    && typeof (value as any).run === 'function',
  )
}

function isWorkflowLoopItemRef(value: unknown): value is WorkflowLoopItemRef {
  return Boolean(value && typeof value === 'object' && (value as any)[WORKFLOW_LOOP_ITEM] === true)
}

function isWorkflowValueRef(value: unknown): value is WorkflowValueRef {
  return Boolean(
    value
    && typeof value === 'object'
    && (value as any)[WORKFLOW_VALUE_REF] === true
    && typeof (value as any).$ref === 'string',
  )
}

function isWorkflowCondition(value: unknown): value is WorkflowCondition {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const keys = Object.keys(value)
  const key = keys[0]
  if (keys.length !== 1 || !key || ![
    'equals', 'not_equals', 'gt', 'gte', 'lt', 'lte', 'and', 'or', 'not',
  ].includes(key)) return false
  const operands = (value as any)[key]
  if (['and', 'or'].includes(key)) {
    return Array.isArray(operands) && operands.every(isWorkflowCondition)
  }
  if (key === 'not') return isWorkflowCondition(operands)
  return Array.isArray(operands) && operands.length === 2
}

function serializeConditionOperand(value: WorkflowConditionOperand): unknown {
  if (isWorkflowValueRef(value)) {
    return {
      $ref: value.$ref,
      ...(value.$path?.length ? { $path: value.$path } : {}),
    }
  }
  return value
}

function serializeWorkflowCondition(condition: WorkflowCondition): Record<string, unknown> {
  if ('not' in condition) return { op: 'not', arg: serializeWorkflowCondition(condition.not) }
  if ('and' in condition) return { op: 'and', args: condition.and.map(serializeWorkflowCondition) }
  if ('or' in condition) return { op: 'or', args: condition.or.map(serializeWorkflowCondition) }

  const [operator, operands] = Object.entries(condition)[0] as [
    'equals' | 'not_equals' | 'gt' | 'gte' | 'lt' | 'lte',
    [WorkflowConditionOperand, WorkflowConditionOperand],
  ]
  return {
    op: operator,
    left: serializeConditionOperand(operands[0]),
    right: serializeConditionOperand(operands[1]),
  }
}

function createWorkflowValueRef(source: 'node' | 'fanout_item' | 'run_input', ref: string, path: string[] = []): any {
  const target: Record<string | symbol, any> = {
    [WORKFLOW_VALUE_REF]: true,
    $source: source,
    $ref: ref,
    $path: path,
    toJSON: () => ({
      [WORKFLOW_VALUE_REF]: true,
      $source: source,
      $ref: ref,
      $path: path,
    }),
  }

  if (source === 'fanout_item' && path.length === 0) {
    target[WORKFLOW_LOOP_ITEM] = true
  }

  return new Proxy(target, {
    get(obj, prop) {
      if (prop === 'then') return undefined
      if (prop in obj || typeof prop === 'symbol') {
        return (obj as any)[prop]
      }
      return createWorkflowValueRef(source, ref, [...path, String(prop)])
    },
  })
}

function createWorkflowIfResultRef(result: WorkflowValueRef, ifNode: string): WorkflowValueRef {
  const ref = createWorkflowValueRef(
    'node',
    `node:${ifNode}`,
    [...(result.$path ?? [])],
  ) as WorkflowValueRef
  return Object.assign(ref, { [WORKFLOW_IF_RESULT]: ifNode })
}

function appendWorkflowValuePath(value: WorkflowValueRef, path: string[]): WorkflowValueRef {
  return createWorkflowValueRef(
    value.$source,
    value.$ref,
    [...(value.$path ?? []), ...path],
  ) as WorkflowValueRef
}

const workflowConditionBuilder: WorkflowConditionBuilder = {
  eq: (left, right) => ({ equals: [left, right] }),
  ne: (left, right) => ({ not_equals: [left, right] }),
  gt: (left, right) => ({ gt: [left, right] }),
  gte: (left, right) => ({ gte: [left, right] }),
  lt: (left, right) => ({ lt: [left, right] }),
  lte: (left, right) => ({ lte: [left, right] }),
  and: (...conditions) => ({ and: conditions }),
  or: (...conditions) => ({ or: conditions }),
  not: condition => ({ not: condition }),
  prop: (value, ...path) => {
    if (path.length === 0 || path.some(segment => !segment)) {
      throw new Error('ctx.cond.prop requires at least one non-empty path segment')
    }
    return appendWorkflowValuePath(value, path)
  },
}

function createRunInputValueRef(path?: string): WorkflowValueRef {
  const segments = (path ?? 'run_input')
    .split('.')
    .filter(Boolean)
  if (segments[0] === 'run_input') segments.shift()
  return createWorkflowValueRef('run_input', 'run_input', segments) as WorkflowValueRef
}

type CallOptions = {
  label?: string
  queue?: string
  runtime?: 'nodejs' | 'python' | 'rust' | 'unknown'
  engine_retry?: { max_attempts?: number }
  retry?: { max_attempts?: number }
  returnType?: 'memory' | 'store' | 'stream'
  streamChunkSize?: number
  onMemoryFail?: 'store' | 'error'
  inputReturnType?: 'memory' | 'store'
  inputOnMemoryFail?: 'store' | 'error'
}

type ChildWorkflowCallOptions = {
  label?: string
  /** Reserved: bounds only the internal dispatch RPC, not the child run's lifetime. */
  timeoutMs?: number
  result?: NodeResultOptions
  inputPolicy?: NodeInputOptions
}

type WorkflowCall = {
  <T = any>(functionId: string): Promise<T>
  <T = any>(functionId: string, input: any): Promise<T>
  <T = any>(functionId: string, input: any, options: CallOptions): Promise<T>
  <T = any>(nodeId: string, functionId: string): Promise<T>
  <T = any>(nodeId: string, functionId: string, input: any): Promise<T>
  <T = any>(nodeId: string, functionId: string, input: any, options: CallOptions): Promise<T>
}

type WorkflowCallWorkflow = {
  <T = any>(workflowId: string): Promise<T>
  <T = any>(workflowId: string, input: any): Promise<T>
  <T = any>(workflowId: string, input: any, options: ChildWorkflowCallOptions): Promise<T>
  <T = any>(nodeId: string, workflowId: string): Promise<T>
  <T = any>(nodeId: string, workflowId: string, input: any): Promise<T>
  <T = any>(nodeId: string, workflowId: string, input: any, options: ChildWorkflowCallOptions): Promise<T>
}

type NodeResultOptions = {
  returnType?: 'memory' | 'store' | 'stream'
  streamChunkSize?: number
  onMemoryFail?: 'store' | 'error'
}

type NodeInputOptions = {
  returnType?: 'memory' | 'store'
  onMemoryFail?: 'store' | 'error'
}

function isCallOptions(value: unknown): value is CallOptions {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const v = value as Record<string, unknown>

  const keys = Object.keys(v)
  if (keys.length === 0) return false

  const allowedKeys = new Set([
    'label',
    'queue',
    'runtime',
    'engine_retry',
    'retry',
    'returnType',
    'streamChunkSize',
    'onMemoryFail',
    'inputReturnType',
    'inputOnMemoryFail',
  ])
  if (keys.some(key => !allowedKeys.has(key))) return false

  if ('label' in v && v.label != null && typeof v.label !== 'string') return false
  if ('queue' in v && v.queue != null && typeof v.queue !== 'string') return false
  if ('runtime' in v && v.runtime != null && !['nodejs', 'python', 'rust', 'unknown'].includes(String(v.runtime))) return false
  if ('returnType' in v && v.returnType != null && !['memory', 'store', 'stream'].includes(String(v.returnType))) return false
  if ('streamChunkSize' in v && v.streamChunkSize != null && (typeof v.streamChunkSize !== 'number' || Number.isNaN(v.streamChunkSize) || v.streamChunkSize <= 0)) return false
  if ('onMemoryFail' in v && v.onMemoryFail != null && !['store', 'error'].includes(String(v.onMemoryFail))) return false
  if ('inputReturnType' in v && v.inputReturnType != null && !['memory', 'store'].includes(String(v.inputReturnType))) return false
  if ('inputOnMemoryFail' in v && v.inputOnMemoryFail != null && !['store', 'error'].includes(String(v.inputOnMemoryFail))) return false

  const hasRetryShape = (candidate: unknown): boolean => {
    if (candidate == null) return true
    if (!candidate || typeof candidate !== 'object' || Array.isArray(candidate)) return false
    const rec = candidate as Record<string, unknown>
    if ('max_attempts' in rec && rec.max_attempts != null && typeof rec.max_attempts !== 'number') return false
    return true
  }

  if ('engine_retry' in v && !hasRetryShape(v.engine_retry)) return false
  if ('retry' in v && !hasRetryShape(v.retry)) return false

  // `label` alone is too ambiguous with normal payload objects.
  return (
    'queue' in v
    || 'runtime' in v
    || 'engine_retry' in v
    || 'retry' in v
    || 'returnType' in v
    || 'streamChunkSize' in v
    || 'onMemoryFail' in v
    || 'inputReturnType' in v
    || 'inputOnMemoryFail' in v
  )
}

function buildResultPolicy(result?: NodeResultOptions): NodeResultOptions {
  return {
    returnType: result?.returnType ?? 'memory',
    ...(result?.streamChunkSize ? { streamChunkSize: result.streamChunkSize } : {}),
    ...(result?.onMemoryFail ? { onMemoryFail: result.onMemoryFail } : {}),
  }
}

function buildInputPolicy(inputPolicy?: NodeInputOptions): NodeInputOptions {
  return {
    returnType: inputPolicy?.returnType ?? 'memory',
    ...(inputPolicy?.onMemoryFail ? { onMemoryFail: inputPolicy.onMemoryFail } : {}),
  }
}

type ParsedCall = {
  nodeId: string
  functionId: string
  input: any
  callOptions?: CallOptions
}

function parseCallArguments(args: any[]): ParsedCall {
  const work = [...args]
  let callOptions: CallOptions | undefined
  const lastArg = work[work.length - 1]
  const hasEmptyOptionsObject
    = work.length >= 3
      && typeof work[0] === 'string'
      && typeof work[1] !== 'string'
      && !!lastArg
      && typeof lastArg === 'object'
      && !Array.isArray(lastArg)
      && Object.keys(lastArg as Record<string, unknown>).length === 0

  if (work.length > 0 && (isCallOptions(lastArg) || hasEmptyOptionsObject)) {
    callOptions = work.pop()
  }

  let nodeId: string
  let functionId: string
  let input: any

  if (work.length === 1) {
    functionId = work[0]
    nodeId = functionId
    input = 'run_input'
  }
  else if (work.length === 2) {
    if (typeof work[0] === 'string' && typeof work[1] === 'string') {
      nodeId = work[0]
      functionId = work[1]
      input = 'run_input'
    }
    else {
      functionId = work[0]
      nodeId = functionId
      input = work[1]
    }
  }
  else {
    nodeId = work[0]
    functionId = work[1]
    input = work[2]
  }

  return {
    nodeId,
    functionId,
    input,
    callOptions,
  }
}

function buildFunctionSpec(functionId: string, callOptions?: CallOptions) {
  if (!callOptions) return functionId
  return {
    id: functionId,
    ...(callOptions.runtime ? { runtime: callOptions.runtime } : {}),
    ...(callOptions.queue ? { queue: callOptions.queue } : {}),
    ...((callOptions.engine_retry || callOptions.retry)
      ? { engine_retry: callOptions.engine_retry ?? callOptions.retry }
      : {}),
  }
}

type ParsedCallWorkflow = {
  nodeId: string
  workflowId: string
  input: any
  options?: ChildWorkflowCallOptions
}

function isChildWorkflowCallOptions(value: unknown): value is ChildWorkflowCallOptions {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const v = value as Record<string, unknown>
  const allowedKeys = new Set(['label', 'timeoutMs', 'result', 'inputPolicy'])
  const keys = Object.keys(v)
  if (keys.length === 0 || keys.some(key => !allowedKeys.has(key))) return false
  return 'timeoutMs' in v || 'result' in v || 'inputPolicy' in v
}

/** Same two/three/four-arg shape as `parseCallArguments`, for `ctx.callWorkflow`. */
function parseCallWorkflowArguments(args: any[]): ParsedCallWorkflow {
  const work = [...args]
  let options: ChildWorkflowCallOptions | undefined
  if (work.length > 0 && isChildWorkflowCallOptions(work[work.length - 1])) {
    options = work.pop()
  }

  let nodeId: string
  let workflowId: string
  let input: any

  if (work.length === 1) {
    workflowId = work[0]
    nodeId = workflowId
    input = 'run_input'
  }
  else if (work.length === 2) {
    if (typeof work[0] === 'string' && typeof work[1] === 'string') {
      nodeId = work[0]
      workflowId = work[1]
      input = 'run_input'
    }
    else {
      workflowId = work[0]
      nodeId = workflowId
      input = work[1]
    }
  }
  else {
    nodeId = work[0]
    workflowId = work[1]
    input = work[2]
  }

  return { nodeId, workflowId, input, options }
}

export type WorkflowHandler<TInput = any, TOutput = any> = (
  input: TInput,
  ctx: WorkflowContext,
) => TOutput | Promise<TOutput>

/** Any schema library with a parse method (Zod, Valibot, etc.) */
type Parseable<T = unknown> = { parse(data: unknown): T }

/** @internal */
type InferHandlerInput<TTriggers extends TriggerConfig[]>
  = [TTriggers[number]['type']] extends ['http'] ? import('./defineFunction').HttpRequest : unknown

export interface WorkflowOptions<TInput = any, TOutput = any, TTriggers extends TriggerConfig[] = TriggerConfig[]> {
  name?: string
  handler: WorkflowHandler<TInput, TOutput>
  description?: string
  hooks?: {
    onStart?: WorkflowHookSpec
    onEnd?: WorkflowHookSpec
    onError?: WorkflowHookSpec
    onDelete?: WorkflowHookSpec
  }
  triggers?: TTriggers
  /** Schema for the handler input. Infers the TypeScript type and auto-extracts JSON Schema for iii. */
  input?: Parseable<TInput>
  /** Schema for the handler output. Infers the TypeScript type and auto-extracts JSON Schema for iii. */
  output?: Parseable<TOutput>
  /**
   * Input transport policy for the workflow invocation payload sent to
   * nworkflow::start (run input only).
   *
   * This does not set or override per-node inputPolicy values.
   */
  inputPolicy?: NodeInputOptions
  request_format?: Record<string, any>
  response_format?: Record<string, any>
}

function resolveWorkflowHookNamespaceDefault(): string {
  const runtimeConfig = useRuntimeConfig() as any
  const nventIii = runtimeConfig?.nvent?.iii
  const value = String(
    nventIii?.namespace?.map?.workflows
    ?? nventIii?.namespace?.default
    ?? 'default',
  ).trim()
  return value.length > 0 ? value : 'default'
}

function normalizeWorkflowHook(spec: WorkflowHookSpec | undefined, defaultNamespace: string): WorkflowHookSpec | undefined {
  if (!spec) return undefined
  if (typeof spec === 'string') {
    const fn = spec.trim()
    if (!fn) return undefined
    return {
      function: fn,
      namespace: defaultNamespace,
    }
  }

  const fn = typeof spec.function === 'string' ? spec.function.trim() : ''
  if (!fn) return undefined

  const namespace = typeof spec.namespace === 'string'
    ? spec.namespace.trim()
    : defaultNamespace
  if (!namespace) {
    throw new Error('[nvent/workflow] hook namespace must not be empty when provided.')
  }

  const normalized: WorkflowHookSpec = {
    function: fn,
    namespace,
  }

  if (spec.input && typeof spec.input === 'object' && !Array.isArray(spec.input)) {
    ;(normalized as any).input = spec.input
  }

  return normalized
}

/**
 * defineWorkflow — declares a functional DAG workflow.
 *
 * Workflows are registered as standard iii functions. When triggered, the
 * handler compiles the local JS workflow definition into a static DAG plan
 * and sends it to the workflow-worker via `nworkflow::start`.
 */
export function defineWorkflow<
  TInSchema extends Parseable<any> | undefined = undefined,
  TOutSchema extends Parseable<any> | undefined = undefined,
  TTriggers extends TriggerConfig[] = TriggerConfig[],
  TInput = TInSchema extends Parseable<infer T> ? T : InferHandlerInput<TTriggers>,
  TOutput = TOutSchema extends Parseable<infer T> ? T : any,
>(
  options: WorkflowOptions<TInput, TOutput, TTriggers>,
) {
  // Extract JSON schemas if provided via input/output
  const request_format = options.request_format ?? (options.input ? extractJsonSchema(options.input) : undefined)
  const response_format = options.response_format ?? (options.output ? extractJsonSchema(options.output) : undefined)
  const workflowInputPolicy = options.inputPolicy
    ? buildInputPolicy(options.inputPolicy)
    : undefined

  const workflow = {
    ...options,
    request_format,
    response_format,
    $workflow: true,
    // The "nvent" generic function handler.
    // When called as a standard function (e.g. via iii.trigger), it compiles
    // the workflow and starts the execution via the workflow-worker.
    async handler(rawInput: TInput) {
      let registeredWorkflowId: string | undefined
      if (rawInput && typeof rawInput === 'object' && '_nventRegisteredWorkflow' in (rawInput as Record<string, unknown>)) {
        const registration = (rawInput as any)._nventRegisteredWorkflow
        registeredWorkflowId = typeof registration?.id === 'string' ? registration.id : undefined
        rawInput = registration?.input as TInput
      }
      // ctx.callWorkflow(...) triggers the target workflow's own registered
      // function id wrapped in `_childWorkflow` (see child_workflow.rs), so the
      // caller_session_id/notify needed for parent/root linkage and completion
      // reconciliation reach nworkflow::start without changing the public
      // top-level trigger contract for any other caller.
      let input: TInput = rawInput
      let childWorkflowCallerSessionId: string | undefined
      let childWorkflowNotify: { function_id: string, queue?: string } | undefined
      let childWorkflowIdempotencyKey: string | undefined
      if (rawInput && typeof rawInput === 'object' && CHILD_WORKFLOW_WRAPPER_KEY in (rawInput as Record<string, unknown>)) {
        const wrapper = (rawInput as Record<string, any>)[CHILD_WORKFLOW_WRAPPER_KEY]
        childWorkflowCallerSessionId = wrapper?.callerSessionId
        childWorkflowIdempotencyKey = wrapper?.idempotencyKey
        childWorkflowNotify = wrapper?.notify
        input = (rawInput as Record<string, any>).input
      }

      const plan = await workflow.compile(input)
      const hookNamespaceDefault = resolveWorkflowHookNamespaceDefault()
      const definitionCandidate: Record<string, unknown> = {
        ...plan,
        // Add workflow metadata for UI display
        metadata: {
          workflow_id: registeredWorkflowId,
          name: options.name,
          description: options.description,
          hooks: options.hooks
            ? {
                on_start: normalizeWorkflowHook(options.hooks.onStart, hookNamespaceDefault),
                on_end: normalizeWorkflowHook(options.hooks.onEnd, hookNamespaceDefault),
                on_error: normalizeWorkflowHook(options.hooks.onError, hookNamespaceDefault),
                on_delete: normalizeWorkflowHook(options.hooks.onDelete, hookNamespaceDefault),
              }
            : undefined,
          created_by_worker: `nvent-nodejs-${process.pid}`,
        },
      }
      const definition = serializeWorkflowDefinitionOrThrow(definitionCandidate)

      const workflowsNamespace = resolveWorkflowHookNamespaceDefault()
      const iii = useIii()
      try {
        return await iii.trigger({
          function_id: 'nworkflow::start',
          payload: {
            definition,
            ...(registeredWorkflowId ? { workflow_id: registeredWorkflowId } : {}),
            input,
            ...(workflowInputPolicy ? { inputPolicy: workflowInputPolicy } : {}),
            ...(childWorkflowCallerSessionId ? { caller_session_id: childWorkflowCallerSessionId } : {}),
            ...(childWorkflowIdempotencyKey ? { idempotency_key: childWorkflowIdempotencyKey } : {}),
            ...(childWorkflowNotify ? { notify: childWorkflowNotify } : {}),
          },
          ...(workflowsNamespace ? { namespace: workflowsNamespace } : {}),
        })
      }
      catch (error) {
        console.error('[nvent/workflow] nworkflow::start invocation failed; definition shape summary:', {
          workflowName: options.name,
          outputFrom: (definition as any)?.output?.from,
          nodes: summarizeWorkflowDefinitionShape(definition as any),
        })
        throw error
      }
    },
    async compile(input: TInput = {} as any) {
      const nodes: Record<string, any> = {}
      const nodeOrder: string[] = []
      let autoNodeCounter = 0
      let controlFrontier: string[] = []
      let activeReduceId: string | null = null
      let activeIfBranch: { if: string, path: 'then' | 'else' } | null = null
      let parallelCollector: string[] | null = null
      let parallelFixedFrontier: string[] | null = null
      const collectNodeRefs = (obj: any, refs: Set<string>) => {
        if (!obj || typeof obj !== 'object') return
        const dynamicRef = (obj as { $ref?: unknown }).$ref
        const dynamicSource = (obj as { $source?: unknown }).$source
        const isValueRef = (obj as { [WORKFLOW_VALUE_REF]?: unknown })[WORKFLOW_VALUE_REF] === true

        if (typeof dynamicRef === 'string' && dynamicRef.startsWith('node:')) {
          // For value refs, only node-based refs create DAG data dependencies.
          if (!isValueRef || dynamicSource === 'node') {
            const refNodeId = dynamicRef.substring('node:'.length)
            if (refNodeId) refs.add(refNodeId)
          }
          return
        }
        if (Array.isArray(obj)) {
          for (const item of obj) collectNodeRefs(item, refs)
          return
        }
        for (const key in obj) collectNodeRefs(obj[key], refs)
      }

      const getDirectDeps = (nodeId: string): string[] => {
        const node = nodes[nodeId]
        return Array.isArray(node?.depends_on) ? node.depends_on : []
      }

      const getAncestors = (nodeId: string): Set<string> => {
        const ancestors = new Set<string>()
        const stack = [...getDirectDeps(nodeId)]

        while (stack.length > 0) {
          const currentId = stack.pop()!
          if (ancestors.has(currentId)) continue
          ancestors.add(currentId)
          stack.push(...getDirectDeps(currentId))
        }

        return ancestors
      }

      const reduceDependencies = (deps: string[]): string[] => {
        const uniqueDeps = [...new Set(deps)]

        return uniqueDeps.filter((candidate) => {
          return !uniqueDeps.some((other) => {
            if (other === candidate) return false
            return getAncestors(other).has(candidate)
          })
        })
      }

      const resolveFanoutOver = (items: any): string => {
        if (items && typeof items === 'object' && '$ref' in items && typeof items.$ref === 'string') {
          const refPath = Array.isArray(items.$path)
            ? items.$path.filter((part: unknown) => typeof part === 'string' && part.length > 0)
            : []
          return refPath.length > 0
            ? `${items.$ref}.${refPath.join('.')}`
            : items.$ref
        }
        if (typeof items === 'string') {
          return items
        }
        throw new Error(`loop requires a node reference or string path, got: ${typeof items}`)
      }

      const resolveLoopMode = (options?: WorkflowLoopOptions): WorkflowLoopMode => {
        if (options?.mode === 'sequential') return 'sequential'
        if (options?.mode === 'batch') return 'batch'
        return 'parallel'
      }

      const resolveLoopBatchSize = (options?: WorkflowLoopOptions): number | undefined => {
        if (options?.mode !== 'batch') return undefined
        if (options?.batchSize == null) return 50
        if (!Number.isInteger(options.batchSize) || options.batchSize <= 0) {
          throw new Error('loop options.batchSize must be a positive integer when mode is batch')
        }
        return options.batchSize
      }

      const resolveLoopItemResultReturnType = (options?: WorkflowLoopOptions): 'memory' | 'store' => {
        if (options?.itemReturnType === 'store') return 'store'
        return 'memory'
      }

      const resolveLoopItemInputReturnType = (options?: WorkflowLoopOptions): 'memory' | 'store' => {
        if (options?.itemInputReturnType === 'store') return 'store'
        return 'memory'
      }

      const applyAutoNodeSuffix = (id: string): string => {
        if (nodes[id]) return `${id}_${++autoNodeCounter}`
        return id
      }

      const toVarNodeIdBase = (key: string): string => {
        const cleaned = String(key || 'var')
          .toLowerCase()
          .replace(/[^a-z0-9_]+/g, '_')
          .replace(/^_+|_+$/g, '')
        return `var_${cleaned || 'value'}`
      }

      const ctx: WorkflowContext = {
        agentConcurrencyGroups: true,
        agentImages: true,
        cond: workflowConditionBuilder,
        value: createRunInputValueRef,
        node: async (id, spec) => {
          const dataDepSet = new Set<string>()
          collectNodeRefs(spec, dataDepSet)

          // A child workflow can receive value refs from its caller. Those refs
          // remain valid in the input template, but their parent nodes are not
          // part of this workflow's local DAG.
          const allDataDeps = [...dataDepSet]
          const localDataDeps = filterLocalWorkflowRefs(allDataDeps, nodes)
          const declaredDeps = Array.isArray(spec.depends_on) ? spec.depends_on : []
          const baseControlDeps = (parallelCollector && parallelFixedFrontier)
            ? parallelFixedFrontier
            : controlFrontier
          const combinedDeps = [...baseControlDeps, ...declaredDeps, ...localDataDeps]
          const dependsOn = reduceDependencies(combinedDeps)

          // Map to Rust NodeDef structure
          const nodeDef: any = {
            label: spec.label,
            depends_on: dependsOn,
            input: normalizeInput(spec.input, localDataDeps),
            fanout: typeof spec.fanout === 'string' ? { over: spec.fanout } : spec.fanout,
            ...(spec.reduce ? { reduce: spec.reduce } : {}),
            ...(spec.reduce_body ? { reduce_body: spec.reduce_body } : {}),
            ...(activeReduceId && !spec.reduce ? { reduce_body: { reduce: activeReduceId } } : {}),
            ...(spec.if ? { if: spec.if } : {}),
            ...(activeIfBranch ? { if_branch: activeIfBranch } : {}),
            result: buildResultPolicy(spec.result),
            ...(spec.inputPolicy ? { inputPolicy: buildInputPolicy(spec.inputPolicy) } : {}),
          }

          // Update control-flow frontier
          if (parallelCollector) {
            parallelCollector.push(id)
          }
          else {
            controlFrontier = [id]
          }

          // If the input was normalized to run_input by the caller, it means they might have
          // passed the whole object expecting it to be filtered. But Rust worker expects
          // { from: "run_input" } or { from: "node:x" }.
          if (nodeDef.input.from === 'run_input' && spec.input && typeof spec.input === 'object' && !spec.input.$ref) {
            // This was likely a raw object passed to call(fn, { ... })
            // In the functional DAG model, we can't pass raw JS objects yet,
            // so we stay with run_input but we should have stopped the warning.
          }

          // Handle executor
          if (spec.agent) {
            nodeDef.agent = spec.agent
            if (isWorkflowValueRef(spec.agent.images)) {
              nodeDef.agent = {
                ...spec.agent,
                images: {
                  $wf_ref: spec.agent.images.$source === 'fanout_item' ? 'fanout_item' : spec.agent.images.$ref,
                  $wf_path: spec.agent.images.$path ?? [],
                },
              }
            }
            if (spec.agentOptions) nodeDef.agentOptions = spec.agentOptions
            if (spec.agentOptions?.concurrencyGroup) {
              const encodeGroupValue = (value: unknown) => isWorkflowValueRef(value)
                ? {
                    $wf_ref: value.$source === 'fanout_item' ? 'fanout_item' : value.$ref,
                    $wf_path: value.$path ?? [],
                  }
                : value
              nodeDef.agentOptions = {
                ...spec.agentOptions,
                concurrencyGroup: {
                  key: encodeGroupValue(spec.agentOptions.concurrencyGroup.key),
                  limit: encodeGroupValue(spec.agentOptions.concurrencyGroup.limit),
                },
              }
            }
          }
          else if (spec.childWorkflow) {
            nodeDef.childWorkflow = spec.childWorkflow
          }
          else if (spec.function) {
            const fnSpec = typeof spec.function === 'string' ? { id: spec.function } : spec.function

            if (!fnSpec.id || typeof fnSpec.id !== 'string') {
              throw new Error(`Invalid function id for workflow node '${id}'.`)
            }

            if (!fnSpec.engine_retry && spec.retry) {
              fnSpec.engine_retry = spec.retry
            }

            // Get runtime from registry instead of guessing
            if (!fnSpec.runtime || !fnSpec.queue || !fnSpec.engine_retry || !nodeDef.label) {
              const execution = await getFunctionExecutionConfig(fnSpec.id)

              if (!nodeDef.label && execution.label) nodeDef.label = execution.label
              if (!fnSpec.runtime) fnSpec.runtime = execution.runtime
              if (!fnSpec.queue && execution.queue) fnSpec.queue = execution.queue
              if (!fnSpec.engine_retry && execution.engine_retry) fnSpec.engine_retry = execution.engine_retry
            }

            nodeDef.function = fnSpec
          }
          else if (spec.executor) {
            // Passthrough for raw executor structure
            Object.assign(nodeDef, spec.executor)
          }

          nodes[id] = nodeDef
          nodeOrder.push(id)
          return createWorkflowValueRef('node', `node:${id}`) as any
        },

        call: async (...args: any[]) => {
          const parsed = parseCallArguments(args)
          const nodeId = applyAutoNodeSuffix(parsed.nodeId)
          const functionSpec = buildFunctionSpec(parsed.functionId, parsed.callOptions)

          return ctx.node(nodeId, {
            label: parsed.callOptions?.label,
            function: functionSpec,
            input: parsed.input,
            result: {
              returnType: parsed.callOptions?.returnType,
              streamChunkSize: parsed.callOptions?.streamChunkSize,
              onMemoryFail: parsed.callOptions?.onMemoryFail,
            },
            ...(parsed.callOptions?.inputReturnType || parsed.callOptions?.inputOnMemoryFail
              ? {
                  inputPolicy: {
                    returnType: parsed.callOptions?.inputReturnType,
                    onMemoryFail: parsed.callOptions?.inputOnMemoryFail,
                  },
                }
              : {}),
          })
        },

        agent: async <T = AgentResult>(spec: AgentInvocationSpec, options?: AgentRuntimeOptions): Promise<T> => {
          const rawId = spec.task?.title || (typeof spec.agent === 'string' ? spec.agent : spec.agent?.id) || 'agent'
          const nodeId = applyAutoNodeSuffix(toVarNodeIdBase(rawId).replace(/^var_/, 'agent_'))
          const response = options?.response
            ? {
                ...options.response,
                ...(options.response.schema !== undefined
                  ? { schema: extractJsonSchema(options.response.schema) }
                  : {}),
              }
            : undefined

          if (options?.response?.schema !== undefined && !response?.schema) {
            throw new Error('[nvent] Agent response schema must be JSON Schema or expose toJsonSchema()')
          }

          return ctx.node(nodeId, {
            label: spec.task?.title ? `Agent: ${spec.task.title}` : (typeof spec.agent === 'string' ? spec.agent : spec.agent?.display?.name ?? 'Agent'),
            agent: spec,
            agentOptions: options ? { ...options, response } : undefined,
            input: spec.input ?? createWorkflowValueRef('run_input', 'run_input'),
            result: options?.result,
          }) as any
        },

        callWorkflow: (async (...args: any[]) => {
          const parsed = parseCallWorkflowArguments(args)
          const nodeId = applyAutoNodeSuffix(parsed.nodeId)

          return ctx.node(nodeId, {
            label: parsed.options?.label,
            childWorkflow: { workflow: parsed.workflowId },
            input: parsed.input,
            result: buildResultPolicy(parsed.options?.result),
            ...(parsed.options?.inputPolicy ? { inputPolicy: buildInputPolicy(parsed.options.inputPolicy) } : {}),
          })
        }) as WorkflowCallWorkflow,

        var: async <T = any>(key: string, value: any, options?: { label?: string }): Promise<T> => {
          const nodeId = applyAutoNodeSuffix(toVarNodeIdBase(key))
          return ctx.node(nodeId, {
            label: options?.label ?? `var:${key}`,
            function: 'nworkflow::internal-var-set',
            input: {
              key,
              value,
            },
          })
        },

        loop: async <T = any>(items: any, fn: (loopCtx: WorkflowLoopContext) => T | Promise<T>, options?: WorkflowLoopOptions): Promise<T> => {
          const fanoutOver = resolveFanoutOver(items)
          const loopMode = resolveLoopMode(options)
          const loopBatchSize = resolveLoopBatchSize(options)
          const loopItemResultReturnType = resolveLoopItemResultReturnType(options)
          const loopItemInputReturnType = resolveLoopItemInputReturnType(options)
          const loopItemRef = createWorkflowValueRef('fanout_item', 'fanout_item') as WorkflowLoopItemRef

          const loopCtx: WorkflowLoopContext = {
            ...ctx,
            item: loopItemRef,
            call: async (...args: any[]) => {
              const parsed = parseCallArguments(args)
              const nodeId = applyAutoNodeSuffix(parsed.nodeId)
              const functionSpec = buildFunctionSpec(parsed.functionId, parsed.callOptions)
              const isItemInput = isWorkflowLoopItemRef(parsed.input)

              return ctx.node(nodeId, {
                label: parsed.callOptions?.label,
                function: functionSpec,
                input: isItemInput ? 'fanout_item' : parsed.input,
                fanout: {
                  over: fanoutOver,
                  ...(loopMode !== 'parallel' ? { mode: loopMode } : {}),
                  ...(loopMode === 'batch' ? { batchSize: loopBatchSize } : {}),
                  ...(loopItemInputReturnType !== 'memory' ? { itemReturnType: loopItemInputReturnType } : {}),
                },
                result: {
                  returnType: parsed.callOptions?.returnType ?? loopItemResultReturnType,
                  streamChunkSize: parsed.callOptions?.streamChunkSize,
                  onMemoryFail: parsed.callOptions?.onMemoryFail,
                },
                ...(parsed.callOptions?.inputReturnType || parsed.callOptions?.inputOnMemoryFail
                  ? {
                      inputPolicy: {
                        returnType: parsed.callOptions?.inputReturnType,
                        onMemoryFail: parsed.callOptions?.inputOnMemoryFail,
                      },
                    }
                  : {}),
              })
            },
            foreach: async (nodeId: string, nestedItems: any, functionId: string) => {
              const nestedOver = resolveFanoutOver(nestedItems)
              return ctx.node(applyAutoNodeSuffix(nodeId), {
                function: functionId,
                input: 'fanout_item',
                fanout: { over: nestedOver },
              })
            },
            callWorkflow: (async (...args: any[]) => {
              const parsed = parseCallWorkflowArguments(args)
              const nodeId = applyAutoNodeSuffix(parsed.nodeId)
              const isItemInput = isWorkflowLoopItemRef(parsed.input)

              return ctx.node(nodeId, {
                label: parsed.options?.label,
                childWorkflow: { workflow: parsed.workflowId },
                input: isItemInput ? 'fanout_item' : parsed.input,
                fanout: {
                  over: fanoutOver,
                  ...(loopMode !== 'parallel' ? { mode: loopMode } : {}),
                  ...(loopMode === 'batch' ? { batchSize: loopBatchSize } : {}),
                  ...(loopItemInputReturnType !== 'memory' ? { itemReturnType: loopItemInputReturnType } : {}),
                },
                result: buildResultPolicy(parsed.options?.result ?? { returnType: loopItemResultReturnType }),
                ...(parsed.options?.inputPolicy ? { inputPolicy: buildInputPolicy(parsed.options.inputPolicy) } : {}),
              })
            }) as WorkflowCallWorkflow,
            loop: async <U = any>(nestedItems: any, nestedFn: (nestedCtx: WorkflowLoopContext) => U | Promise<U>, nestedOptions?: WorkflowLoopOptions): Promise<U> => {
              return ctx.loop(nestedItems, nestedFn, nestedOptions)
            },
          }

          return await fn(loopCtx)
        },

        reduce: async <TItem = any, TAccumulator = any>(
          items: any,
          initial: TAccumulator,
          fn: (accumulator: TAccumulator, item: TItem, iteration: WorkflowReduceContext) => TAccumulator | Promise<TAccumulator>,
          options?: WorkflowReduceOptions,
        ): Promise<TAccumulator> => {
          const over = resolveFanoutOver(items)
          const mode = options?.mode ?? 'sequential'
          if (mode !== 'sequential') {
            throw new Error(`reduce options.mode must be sequential, got: ${mode}`)
          }

          const reduceId = applyAutoNodeSuffix('reduce')
          const previousFrontier = [...controlFrontier]
          const bodyStart = nodeOrder.length
          const iterationContext: WorkflowReduceContext = {
            ...ctx,
            item: createWorkflowValueRef('fanout_item', 'reduce_item') as WorkflowLoopItemRef,
            accumulator: createWorkflowValueRef('node', `reduce:${reduceId}:accumulator`) as WorkflowValueRef,
            index: createWorkflowValueRef('node', `reduce:${reduceId}:index`) as WorkflowValueRef,
            step: ctx.call,
          }

          // Compile the body once against symbolic iteration references. The worker
          // will execute these nodes under the durable reduce checkpoint.
          const previousReduceId = activeReduceId
          activeReduceId = reduceId
          try {
            await fn(
              iterationContext.accumulator as TAccumulator,
              iterationContext.item as TItem,
              iterationContext,
            )
          }
          finally {
            activeReduceId = previousReduceId
          }
          const body = nodeOrder.slice(bodyStart)
          for (const bodyNodeId of body) {
            nodes[bodyNodeId].reduce_body = { reduce: reduceId }
          }
          controlFrontier = previousFrontier

          return ctx.node(reduceId, {
            input: { from: over },
            reduce: {
              over,
              mode,
              initial,
              ...(options?.itemReturnType ? { itemReturnType: options.itemReturnType } : {}),
              ...(options?.accumulatorReturnType ? { accumulatorReturnType: options.accumulatorReturnType } : {}),
              body,
            },
          }) as Promise<TAccumulator>
        },

        if: async <T = any>(
          condition: WorkflowValueRef | WorkflowCondition | boolean,
          thenFn: (branchCtx: WorkflowContext) => T | Promise<T>,
          elseFn?: (branchCtx: WorkflowContext) => T | Promise<T>,
        ): Promise<T> => {
          const ifId = applyAutoNodeSuffix('if')
          const conditionSpec = typeof condition === 'boolean'
            ? { source: condition }
            : isWorkflowCondition(condition)
              ? { source: true, predicate: serializeWorkflowCondition(condition) }
              : {
                  source: condition.$ref,
                  ...(condition.$path?.length ? { path: condition.$path } : {}),
                }
          const previousFrontier = [...controlFrontier]

          await ctx.node(ifId, {
            input: { from: 'run_input' },
            if: conditionSpec,
          })

          const compileBranch = async (
            path: 'then' | 'else',
            fn?: (branchCtx: WorkflowContext) => T | Promise<T>,
          ): Promise<{ result?: T, frontier: string[] }> => {
            if (!fn) return { frontier: [] }
            const savedBranch = activeIfBranch
            const savedFrontier = [...controlFrontier]
            activeIfBranch = { if: ifId, path }
            controlFrontier = [ifId]
            try {
              const result = await fn(ctx)
              return { result, frontier: [...controlFrontier] }
            }
            finally {
              activeIfBranch = savedBranch
              controlFrontier = savedFrontier
            }
          }

          const thenBranch = await compileBranch('then', thenFn)
          const elseBranch = await compileBranch('else', elseFn)
          const thenFrontier = thenBranch.frontier
          const elseFrontier = elseBranch.frontier
          const branchFrontier = [...new Set([...thenFrontier, ...elseFrontier])]
          controlFrontier = branchFrontier.length > 0 ? branchFrontier : previousFrontier

          const result = thenBranch.result ?? elseBranch.result
          if (
            thenBranch.result
            && elseBranch.result
            && isWorkflowValueRef(thenBranch.result)
            && isWorkflowValueRef(elseBranch.result)
          ) {
            return createWorkflowIfResultRef(thenBranch.result, ifId) as T
          }
          return result as T
        },

        branch: <T = any>(fn: (c: WorkflowContext) => T | Promise<T>): WorkflowParallelBranch<T> => ({
          [WORKFLOW_BRANCH]: true,
          run: fn,
        }),

        foreach: async (nodeId: string, items: any, functionId: string) => {
          // Extract the 'from' reference from items if it's a node reference
          let fanoutOver: string
          if (items && typeof items === 'object' && items.$ref) {
            fanoutOver = items.$ref
          }
          else if (typeof items === 'string') {
            fanoutOver = items
          }
          else {
            throw new TypeError(`foreach requires a node reference or string path, got: ${typeof items}`)
          }

          return ctx.node(nodeId, {
            function: functionId,
            input: 'fanout_item',
            fanout: { over: fanoutOver },
          })
        },

        all: async <T extends readonly unknown[]>(fn: (c: WorkflowContext) => T | Promise<T>) => {
          const previousCollector = parallelCollector
          const previousFrontier = [...controlFrontier]
          const previousFixedFrontier = parallelFixedFrontier

          // Activate collection BEFORE creating tasks so sibling calls inside
          // fn(ctx) are compiled from the same frontier (true parallel leaves).
          parallelCollector = []
          parallelFixedFrontier = [...previousFrontier]
          const tasks = await fn(ctx)
          const taskList = Array.from(tasks as readonly unknown[])

          // Branch mode: each branch starts from the same pre-all frontier,
          // but can advance sequentially inside the branch.
          if (taskList.some(task => isWorkflowParallelBranch(task))) {
            const branchResults: unknown[] = Array.from({ length: taskList.length })

            // Resolve non-branch tasks first while collector is active.
            // This avoids races where still-running legacy tasks would mutate
            // collector while branch mode temporarily isolates frontier state.
            for (let i = 0; i < taskList.length; i++) {
              const task = taskList[i]
              if (!isWorkflowParallelBranch(task)) {
                branchResults[i] = await Promise.resolve(task)
              }
            }

            const completedParallelNodes: string[] = [...(parallelCollector ?? [])]

            for (let i = 0; i < taskList.length; i++) {
              const task = taskList[i]
              if (!isWorkflowParallelBranch(task)) {
                continue
              }

              const savedCollector: string[] | null = parallelCollector
              const savedFrontier = [...controlFrontier]
              const savedFixedFrontier: string[] | null = parallelFixedFrontier

              parallelCollector = null
              parallelFixedFrontier = null
              controlFrontier = [...previousFrontier]

              const branchResult = await task.run(ctx)
              branchResults[i] = branchResult

              if (controlFrontier.length > 0) {
                completedParallelNodes.push(...controlFrontier)
              }

              parallelCollector = savedCollector
              parallelFixedFrontier = savedFixedFrontier
              controlFrontier = savedFrontier
            }

            const mergedFrontier = completedParallelNodes.length > 0
              ? reduceDependencies(completedParallelNodes)
              : previousFrontier

            parallelCollector = previousCollector
            parallelFixedFrontier = previousFixedFrontier
            if (parallelCollector) {
              parallelCollector.push(...mergedFrontier)
            }
            else {
              controlFrontier = mergedFrontier
            }

            return branchResults as any
          }

          // Legacy mode: every task in this all() block is an independent parallel leaf.
          const results = await Promise.all(taskList)
          const completedParallelNodes = parallelCollector
          parallelCollector = previousCollector
          parallelFixedFrontier = previousFixedFrontier

          if ((completedParallelNodes?.length ?? 0) > 0) {
            if (parallelCollector) {
              parallelCollector.push(...completedParallelNodes)
            }
            else {
              controlFrontier = reduceDependencies(completedParallelNodes)
            }
          }
          else if (!parallelCollector) {
            controlFrontier = previousFrontier
          }

          return results as any
        },
      }

      const result = await options.handler(input, ctx)
      let outputNode = ''
      if (result && typeof result === 'object' && (result as any)[WORKFLOW_IF_RESULT]) {
        outputNode = (result as any)[WORKFLOW_IF_RESULT]
      }
      else if (result && typeof result === 'object' && (result as any).$ref) {
        outputNode = (result as any).$ref.replace('node:', '')
      }
      else if (nodeOrder.length > 0) {
        outputNode = nodeOrder[nodeOrder.length - 1]!
      }

      return {
        nodes,
        output: { from: outputNode },
      }
    },
  }

  return workflow
}
