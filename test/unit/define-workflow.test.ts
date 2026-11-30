import { beforeEach, describe, expect, it, vi } from 'vitest'

import { defineWorkflow } from '../../packages/nvent/src/runtime/nitro/utils/defineWorkflow'

const registryMock: { functions: any[] } = { functions: [] }
const triggerMock = vi.fn()
const runtimeConfigMock: any = {
  nvent: {
    iii: {
      namespace: {
        default: 'default',
        map: {
          workflows: 'default',
        },
      },
    },
  },
}

vi.mock('#nvent/iii-registry', () => ({
  default: registryMock,
  registry: registryMock,
}))

vi.mock('#imports', () => ({
  useIii: () => ({
    trigger: triggerMock,
  }),
  useRuntimeConfig: () => runtimeConfigMock,
}))

describe('defineWorkflow compilation', () => {
  beforeEach(() => {
    registryMock.functions = []
    triggerMock.mockReset()
    runtimeConfigMock.nvent.iii.namespace.default = 'default'
    runtimeConfigMock.nvent.iii.namespace.map.workflows = 'default'
  })

  it('exposes separately retryable steps inside a reduce iteration', async () => {
    const workflow = defineWorkflow({
      name: 'reduce-steps',
      async handler(_input, ctx) {
        const items = await ctx.call('load-items')
        return ctx.reduce(items, [], async (_accumulator, item, iteration) => {
          const prepared = await iteration.step('prepare-item', 'prepare-item', item, {
            retry: { max_attempts: 3 },
          })
          return iteration.step('synthesize-item', 'synthesize-item', prepared)
        })
      },
    })

    const plan = await workflow.compile({})

    expect(plan.nodes['prepare-item'].reduce_body).toEqual({ reduce: 'reduce' })
    expect(plan.nodes['synthesize-item'].reduce_body).toEqual({ reduce: 'reduce' })
    expect(plan.nodes['synthesize-item'].input).toEqual({ from: 'node:prepare-item' })
    expect(plan.nodes['prepare-item'].function.engine_retry).toEqual({ max_attempts: 3 })
  })

  it('preserves opt-in agent failure data and native routing in reduce bodies', async () => {
    const workflow = defineWorkflow({
      name: 'recover-agent',
      async handler(_input, ctx) {
        const routing = await ctx.call('resolve-routing')
        const items = await ctx.call('load-items')
        return ctx.reduce(items, [], async (_accumulator, item, iteration) => {
          const result = await iteration.agent({ input: item }, {
            onError: 'return-error',
            model: iteration.cond.prop(routing, 'model'),
            provider: iteration.cond.prop(routing, 'provider'),
            concurrencyGroup: {
              key: iteration.cond.prop(routing, 'group'),
              limit: iteration.cond.prop(routing, 'limit'),
            },
          })
          return iteration.call('materialize-result', { result })
        })
      },
    })

    const plan = await workflow.compile({})
    const agent = plan.nodes.agent_agent
    expect(agent.agentOptions.onError).toBe('return-error')
    expect(agent.agentOptions.model).toMatchObject({ $ref: 'node:resolve-routing', $path: ['model'] })
    expect(agent.agentOptions.provider).toMatchObject({ $ref: 'node:resolve-routing', $path: ['provider'] })
    expect(agent.agentOptions.concurrencyGroup).toEqual({
      key: { $wf_ref: 'node:resolve-routing', $wf_path: ['group'] },
      limit: { $wf_ref: 'node:resolve-routing', $wf_path: ['limit'] },
    })
    expect(agent.reduce_body).toEqual({ reduce: 'reduce' })
    expect(plan.nodes['materialize-result'].depends_on).toContain('agent_agent')
    expect(plan.nodes['materialize-result'].input.value).toBeDefined()
  })

  it('preserves disabled agent message streaming in the workflow plan', async () => {
    const workflow = defineWorkflow({
      name: 'result-only-agent',
      async handler(_input, ctx) {
        return ctx.agent({ prompt: 'Return only the final answer.' }, {
          stream: { enabled: false },
          result: { returnType: 'memory' },
        })
      },
    })

    const plan = await workflow.compile({})

    expect(plan.nodes.agent_agent.agentOptions.stream).toEqual({ enabled: false })
    expect(plan.nodes.agent_agent.agentOptions.onError).toBeUndefined()
    expect(plan.nodes.agent_agent.result).toEqual({ returnType: 'memory' })
    expect(plan.nodes.agent_agent.label).toBe('Agent')
  })

  it('preserves image inputs and advertises native image transport', async () => {
    const workflow = defineWorkflow({
      name: 'image-agent',
      async handler(_input, ctx) {
        expect(ctx.agentImages).toBe(true)
        const prepared = await ctx.call<{ images: Array<{ mime: 'image/jpeg', data: string }> }>('prepare-images', {})
        return ctx.agent({ prompt: 'Check the series boundaries.', images: prepared.images })
      },
    })
    const plan = await workflow.compile({})
    expect(plan.nodes.agent_agent.agent.images).toEqual({ $wf_ref: 'node:prepare-images', $wf_path: ['images'] })
    expect(plan.nodes.agent_agent.depends_on).toContain('prepare-images')
  })

  it('distinguishes named agent nodes from workflow variables', async () => {
    const workflow = defineWorkflow({
      name: 'named-agent',
      async handler(_input, ctx) {
        await ctx.var('extract_value', true)
        return ctx.agent({ prompt: 'Extract value', task: { title: 'extract-value' } })
      },
    })

    const plan = await workflow.compile({})
    expect(plan.nodes.var_extract_value.function.id).toBe('nworkflow::internal-var-set')
    expect(plan.nodes.agent_extract_value.label).toBe('Agent: extract-value')
    expect(plan.nodes.agent_extract_value.agent).toBeDefined()
  })

  it('preserves harness provider and folder options in the workflow plan', async () => {
    const workflow = defineWorkflow({
      name: 'folder-agent',
      async handler(_input, ctx) {
        return ctx.agent({ prompt: 'Review this project.' }, {
          model: 'test-model',
          provider: 'test-provider',
          folder: '/workspace/project',
        })
      },
    })

    const plan = await workflow.compile({})

    expect(plan.nodes.agent_agent.agentOptions.provider).toBe('test-provider')
    expect(plan.nodes.agent_agent.agentOptions.folder).toBe('/workspace/project')
  })

  it('keeps control-flow deps separate from older data refs after a parallel block', async () => {
    const workflow = defineWorkflow({
      name: 'multi-step',
      async handler(input: { text: string, seconds: number }, ctx) {
        const processed = await ctx.call('process-text', input)

        await ctx.all(c => [
          c.call('wait', input),
          c.call('process-text', { text: 'Parallel internal task' }),
        ] as const)

        return ctx.call('analyze-text', processed)
      },
    })

    const plan = await workflow.compile({ text: 'Hello', seconds: 5 })

    expect(plan.nodes['process-text'].depends_on).toEqual([])
    expect(plan.nodes.wait.depends_on).toEqual(['process-text'])
    expect(plan.nodes['process-text_1'].depends_on).toEqual(['process-text'])
    expect(plan.nodes['analyze-text'].depends_on).toEqual(['wait', 'process-text_1'])
    expect(plan.nodes['analyze-text'].input).toEqual({ from: 'node:process-text' })
  })

  it('restores a single sequential frontier after a parallel block', async () => {
    const workflow = defineWorkflow({
      name: 'sequential-after-parallel',
      async handler(input: { text: string }, ctx) {
        await ctx.call('first-step', input)

        await ctx.all(c => [
          c.call('parallel-a', input),
          c.call('parallel-b', input),
        ] as const)

        const joined = await ctx.call('join-step', input)
        return ctx.call('final-step', joined)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['first-step'].depends_on).toEqual([])
    expect(plan.nodes['parallel-a'].depends_on).toEqual(['first-step'])
    expect(plan.nodes['parallel-b'].depends_on).toEqual(['first-step'])
    expect(plan.nodes['join-step'].depends_on).toEqual(['parallel-a', 'parallel-b'])
    expect(plan.nodes['final-step'].depends_on).toEqual(['join-step'])
  })

  it('uses only the most recent parallel frontier for later steps', async () => {
    const workflow = defineWorkflow({
      name: 'multiple-parallel-blocks',
      async handler(input: { text: string }, ctx) {
        const original = await ctx.call('first-step', input)

        await ctx.all(c => [
          c.call('parallel-a', input),
          c.call('parallel-b', input),
        ] as const)

        await ctx.all(c => [
          c.call('parallel-c', input),
          c.call('parallel-d', input),
        ] as const)

        return ctx.call('final-step', original)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['parallel-c'].depends_on).toEqual(['parallel-a', 'parallel-b'])
    expect(plan.nodes['parallel-d'].depends_on).toEqual(['parallel-a', 'parallel-b'])
    expect(plan.nodes['final-step'].depends_on).toEqual(['parallel-c', 'parallel-d'])
    expect(plan.nodes['final-step'].input).toEqual({ from: 'node:first-step' })
  })

  it('merges nested parallel branches into the active frontier', async () => {
    const workflow = defineWorkflow({
      name: 'nested-parallel-blocks',
      async handler(input: { text: string }, ctx) {
        await ctx.call('seed-step', input)

        await ctx.all(c => [
          c.call('outer-a', input),
          c.all(inner => [
            inner.call('inner-a', input),
            inner.call('inner-b', input),
          ] as const),
        ] as const)

        return ctx.call('final-step', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['outer-a'].depends_on).toEqual(['seed-step'])
    expect(plan.nodes['inner-a'].depends_on).toEqual(['seed-step'])
    expect(plan.nodes['inner-b'].depends_on).toEqual(['seed-step'])
    expect(plan.nodes['final-step'].depends_on).toEqual(['outer-a', 'inner-a', 'inner-b'])
  })

  it('keeps foreach behind the latest parallel frontier while reading its fanout source', async () => {
    const workflow = defineWorkflow({
      name: 'foreach-after-parallel',
      async handler(input: { text: string[] }, ctx) {
        const items = await ctx.call('load-items', input)

        await ctx.all(c => [
          c.call('wait', input),
          c.call('prepare-batch', input),
        ] as const)

        return ctx.foreach('process-each', items, 'process-item')
      },
    })

    const plan = await workflow.compile({ text: ['a', 'b'] })

    expect(plan.nodes['wait'].depends_on).toEqual(['load-items'])
    expect(plan.nodes['prepare-batch'].depends_on).toEqual(['load-items'])
    expect(plan.nodes['process-each'].depends_on).toEqual(['wait', 'prepare-batch'])
    expect(plan.nodes['process-each'].fanout).toEqual({ over: 'node:load-items' })
    expect(plan.nodes['process-each'].input).toEqual({ from: 'fanout_item' })
  })

  it('merges explicit depends_on overrides with the active control frontier', async () => {
    const workflow = defineWorkflow({
      name: 'explicit-dep-override',
      async handler(input: { text: string }, ctx) {
        const first = await ctx.call('first-step', input)
        const second = await ctx.call('second-step', input)

        return ctx.node('custom-step', {
          function: 'custom-fn',
          input: first,
          depends_on: ['first-step', 'second-step'],
        })
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['first-step'].depends_on).toEqual([])
    expect(plan.nodes['second-step'].depends_on).toEqual(['first-step'])
    expect(plan.nodes['custom-step'].depends_on).toEqual(['second-step'])
    expect(plan.nodes['custom-step'].input).toEqual({ from: 'node:first-step' })
  })

  it('keeps join inputs focused on the latest frontier after a parallel block', async () => {
    const workflow = defineWorkflow({
      name: 'join-after-parallel',
      async handler(input: { text: string }, ctx) {
        const seed = await ctx.call('seed-step', input)

        const [branchA, branchB] = await ctx.all(c => [
          c.call('branch-a', seed),
          c.call('branch-b', seed),
        ] as const)

        return ctx.call('merge-step', [branchA, branchB])
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['branch-a'].depends_on).toEqual(['seed-step'])
    expect(plan.nodes['branch-b'].depends_on).toEqual(['seed-step'])
    expect(plan.nodes['merge-step'].depends_on).toEqual(['branch-a', 'branch-b'])
    expect(plan.nodes['merge-step'].input).toEqual({ from: ['node:branch-a', 'node:branch-b'] })
  })

  it('restores the previous frontier when a parallel block is empty', async () => {
    const workflow = defineWorkflow({
      name: 'empty-parallel-block',
      async handler(input: { text: string }, ctx) {
        await ctx.call('first-step', input)
        await ctx.all(() => [] as const)
        return ctx.call('final-step', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['first-step'].depends_on).toEqual([])
    expect(plan.nodes['final-step'].depends_on).toEqual(['first-step'])
  })

  it('supports sequential steps inside each parallel branch via ctx.branch', async () => {
    const workflow = defineWorkflow({
      name: 'parallel-branches-with-sequences',
      async handler(input: { text: string }, ctx) {
        await ctx.call('seed', input)

        await ctx.all(c => [
          c.branch(async (b) => {
            const a1 = await b.call('branch-a-step-1', input)
            return b.call('branch-a-step-2', a1)
          }),
          c.branch(async (b) => {
            const b1 = await b.call('branch-b-step-1', input)
            return b.call('branch-b-step-2', b1)
          }),
        ] as const)

        return ctx.call('join', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes.seed.depends_on).toEqual([])

    expect(plan.nodes['branch-a-step-1'].depends_on).toEqual(['seed'])
    expect(plan.nodes['branch-a-step-2'].depends_on).toEqual(['branch-a-step-1'])

    expect(plan.nodes['branch-b-step-1'].depends_on).toEqual(['seed'])
    expect(plan.nodes['branch-b-step-2'].depends_on).toEqual(['branch-b-step-1'])

    expect(plan.nodes.join.depends_on).toEqual(['branch-a-step-2', 'branch-b-step-2'])
  })

  it('compiles a durable if/else with both branch paths marked', async () => {
    const workflow = defineWorkflow({
      name: 'durable-if-else',
      async handler(input: { enabled: boolean }, ctx) {
        const decision = await ctx.call('load-decision', input)
        await ctx.if(
          decision,
          branch => branch.call('then-step', decision),
          branch => branch.call('else-step', decision),
        )
        return ctx.call('after-if', input)
      },
    })

    const plan = await workflow.compile({ enabled: true })

    expect(plan.nodes.if.if).toEqual({ source: 'node:load-decision' })
    expect(plan.nodes['then-step'].if_branch).toEqual({ if: 'if', path: 'then' })
    expect(plan.nodes['else-step'].if_branch).toEqual({ if: 'if', path: 'else' })
    expect(plan.nodes['then-step'].depends_on).toEqual(['if'])
    expect(plan.nodes['else-step'].depends_on).toEqual(['if'])
    expect(plan.nodes['after-if'].depends_on).toEqual(['then-step', 'else-step'])
  })

  it('serializes an equals predicate with node references', async () => {
    const workflow = defineWorkflow({
      name: 'durable-if-equals',
      async handler(input: { status: string }, ctx) {
        const decision = await ctx.call('load-decision', input)
        await ctx.if(
          { equals: [decision.status, 'ready'] },
          branch => branch.call('then-step', decision),
        )
        return ctx.call('after-if', input)
      },
    })

    const plan = await workflow.compile({ status: 'ready' })

    expect(plan.nodes.if.if).toEqual({
      source: true,
      predicate: {
        op: 'equals',
        left: { $ref: 'node:load-decision', $path: ['status'] },
        right: 'ready',
      },
    })
  })

  it('serializes numeric and logical predicates', async () => {
    const workflow = defineWorkflow({
      name: 'durable-if-logic',
      async handler(input: { score: number }, ctx) {
        const decision = await ctx.call('load-decision', input)
        await ctx.if(
          {
            and: [
              { gte: [decision.score, 7] },
              { not: { equals: [decision.active, false] } },
            ],
          },
          branch => branch.call('then-step', decision),
        )
        return ctx.call('after-if', input)
      },
    })

    const plan = await workflow.compile({ score: 8 })

    expect(plan.nodes.if.if).toEqual({
      source: true,
      predicate: {
        op: 'and',
        args: [
          {
            op: 'gte',
            left: { $ref: 'node:load-decision', $path: ['score'] },
            right: 7,
          },
          {
            op: 'not',
            arg: {
              op: 'equals',
              left: { $ref: 'node:load-decision', $path: ['active'] },
              right: false,
            },
          },
        ],
      },
    })
  })

  it('serializes condition helpers and run-input references', async () => {
    const workflow = defineWorkflow({
      name: 'durable-if-helper-api',
      async handler(_input: { mode: string, count: number }, ctx) {
        const condition = ctx.cond.and(
          ctx.cond.eq(ctx.value('mode'), 'fast'),
          ctx.cond.gt(ctx.cond.prop(ctx.value('run_input'), 'count'), 0),
        )
        await ctx.if(condition, branch => branch.call('then-step'))
        return ctx.call('after-if')
      },
    })

    const plan = await workflow.compile({ mode: 'fast', count: 2 })

    expect(plan.nodes.if.if).toEqual({
      source: true,
      predicate: {
        op: 'and',
        args: [
          {
            op: 'equals',
            left: { $ref: 'run_input', $path: ['mode'] },
            right: 'fast',
          },
          {
            op: 'gt',
            left: { $ref: 'run_input', $path: ['count'] },
            right: 0,
          },
        ],
      },
    })
  })

  it('allows nested all inside a branch and still merges at branch tip', async () => {
    const workflow = defineWorkflow({
      name: 'nested-all-inside-branch',
      async handler(input: { text: string }, ctx) {
        await ctx.call('seed', input)

        await ctx.all(c => [
          c.branch(async (b) => {
            const first = await b.call('a1', input)
            await b.all(inner => [
              inner.call('a2_left', first),
              inner.call('a2_right', first),
            ] as const)
            return b.call('a3', input)
          }),
          c.branch(async (b) => {
            return b.call('b1', input)
          }),
        ] as const)

        return ctx.call('final', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes.a1.depends_on).toEqual(['seed'])
    expect(plan.nodes.a2_left.depends_on).toEqual(['a1'])
    expect(plan.nodes.a2_right.depends_on).toEqual(['a1'])
    expect(plan.nodes.a3.depends_on).toEqual(['a2_left', 'a2_right'])
    expect(plan.nodes.b1.depends_on).toEqual(['seed'])
    expect(plan.nodes.final.depends_on).toEqual(['a3', 'b1'])
  })

  it('injects workflow queue from registry function metadata', async () => {
    registryMock.functions = [{
      id: 'queue-aware-fn',
      runtime: 'python',
      workflow: { queue: 'critical-workflows', engine_retry: { max_attempts: 4 } },
    }]

    const workflow = defineWorkflow({
      name: 'queue-propagation',
      async handler(input: { text: string }, ctx) {
        return ctx.call('queue-aware-fn', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['queue-aware-fn'].function).toMatchObject({
      id: 'queue-aware-fn',
      runtime: 'python',
      queue: 'critical-workflows',
      engine_retry: { max_attempts: 4 },
    })
  })

  it('allows call-level retry override over registry workflow defaults', async () => {
    registryMock.functions = [{
      id: 'queue-aware-fn',
      runtime: 'python',
      workflow: { queue: 'critical-workflows', engine_retry: { max_attempts: 4 } },
    }]

    const workflow = defineWorkflow({
      name: 'retry-override',
      async handler(input: { text: string }, ctx) {
        return ctx.call('queue-aware-fn', input, {
          engine_retry: { max_attempts: 1 },
          queue: 'heartbeat',
        })
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['queue-aware-fn'].function).toMatchObject({
      id: 'queue-aware-fn',
      runtime: 'python',
      queue: 'heartbeat',
      engine_retry: { max_attempts: 1 },
    })
  })

  it('allows node-level retry override over registry workflow defaults', async () => {
    registryMock.functions = [{
      id: 'queue-aware-fn',
      runtime: 'python',
      workflow: { queue: 'critical-workflows', engine_retry: { max_attempts: 4 } },
    }]

    const workflow = defineWorkflow({
      name: 'retry-node-override',
      async handler(input: { text: string }, ctx) {
        return ctx.node('custom-node', {
          function: 'queue-aware-fn',
          input,
          retry: { max_attempts: 2 },
        })
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['custom-node'].function).toMatchObject({
      id: 'queue-aware-fn',
      runtime: 'python',
      queue: 'critical-workflows',
      engine_retry: { max_attempts: 2 },
    })
  })

  it('compiles loop with sequential per-item calls', async () => {
    const workflow = defineWorkflow({
      name: 'loop-sequential',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('load-items', input)

        const processed = await ctx.loop(items, async (loop) => {
          const prepared = await loop.call('prepare-item', loop.item)
          return loop.call('process-item', prepared)
        }, { mode: 'sequential' })

        return ctx.call('finalize', processed)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['prepare-item'].fanout).toEqual({ over: 'node:load-items', mode: 'sequential' })
    expect(plan.nodes['prepare-item'].input).toEqual({ from: 'fanout_item' })
    expect(plan.nodes['prepare-item'].depends_on).toEqual(['load-items'])

    expect(plan.nodes['process-item'].fanout).toEqual({ over: 'node:load-items', mode: 'sequential' })
    expect(plan.nodes['process-item'].input).toEqual({ from: 'node:prepare-item' })
    expect(plan.nodes['process-item'].depends_on).toEqual(['prepare-item'])

    expect(plan.nodes['finalize'].depends_on).toEqual(['process-item'])
  })

  it('compiles a sequential reduce with an accumulator contract', async () => {
    const workflow = defineWorkflow({
      name: 'reduce-sequential',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('load-items', input)

        const total = await ctx.reduce(items, 0, async (_accumulator, _item, iteration) => {
          return iteration.call('add-item', {
            accumulator: iteration.accumulator,
            item: iteration.item,
            index: iteration.index,
          })
        }, {
          mode: 'sequential',
          itemReturnType: 'store',
          accumulatorReturnType: 'store',
        })

        return ctx.call('finalize', total)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes.reduce.reduce).toMatchObject({
      over: 'node:load-items',
      mode: 'sequential',
      initial: 0,
      itemReturnType: 'store',
      accumulatorReturnType: 'store',
      body: ['add-item'],
    })
    expect(plan.nodes['add-item'].reduce_body).toEqual({ reduce: 'reduce' })
    expect(plan.nodes['add-item'].input).toEqual({
      from: 'run_input',
      value: {
        accumulator: { $wf_ref: 'reduce:reduce:accumulator', $wf_path: [] },
        item: { $wf_ref: 'fanout_item', $wf_path: [] },
        index: { $wf_ref: 'reduce:reduce:index', $wf_path: [] },
      },
    })
    expect(plan.nodes.finalize.depends_on).toEqual(['reduce'])
  })

  it('compiles loop with batch mode and batchSize', async () => {
    const workflow = defineWorkflow({
      name: 'loop-batch',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('load-items', input)

        const processed = await ctx.loop(items, async (loop) => {
          return loop.call('process-item', loop.item)
        }, { mode: 'batch', batchSize: 25 })

        return ctx.call('finalize', processed)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['process-item'].fanout).toEqual({
      over: 'node:load-items',
      mode: 'batch',
      batchSize: 25,
    })
  })

  it('supports loop sources from nested node result paths', async () => {
    const workflow = defineWorkflow({
      name: 'loop-nested-path',
      async handler(input: { text: string }, ctx) {
        const data = await ctx.call('load-data', input)

        const processed = await ctx.loop(data.items, async (loop) => {
          return loop.call('process-item', loop.item)
        })

        return ctx.call('finalize', processed)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['process-item'].fanout).toEqual({
      over: 'node:load-data.items',
    })
  })

  it('supports loops inside parallel all blocks', async () => {
    const workflow = defineWorkflow({
      name: 'loop-in-all',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('load-items', input)

        await ctx.all(c => [
          c.loop(items, async (loop) => {
            const a = await loop.call('branch-a-item', loop.item)
            return loop.call('branch-a-item-final', a)
          }),
          c.call('audit', input),
        ] as const)

        return ctx.call('done', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['branch-a-item'].fanout).toEqual({ over: 'node:load-items' })
    expect(plan.nodes['branch-a-item-final'].fanout).toEqual({ over: 'node:load-items' })
    expect(plan.nodes['branch-a-item'].depends_on).toEqual(['load-items'])
    expect(plan.nodes['audit'].depends_on).toEqual(['load-items'])
    expect([...plan.nodes['done'].depends_on].sort()).toEqual(['audit', 'branch-a-item-final'])
  })

  it('maps loop itemReturnType to loop node result returnType', async () => {
    const workflow = defineWorkflow({
      name: 'loop-item-result-store',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('load-items', input)
        const result = await ctx.loop(items, async (loop) => {
          return loop.call('process-item', loop.item)
        }, { itemReturnType: 'store' })

        return ctx.call('finalize', result)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['process-item'].result).toMatchObject({
      returnType: 'store',
    })
    expect(plan.nodes['process-item'].fanout).toEqual({
      over: 'node:load-items',
    })
  })

  it('does not leak loop itemReturnType to sibling loops', async () => {
    const workflow = defineWorkflow({
      name: 'loop-item-result-store-is-scoped',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('load-items', input)

        await ctx.loop(items, async (loop) => {
          return loop.call('branch-a-item', loop.item)
        }, { itemReturnType: 'store' })

        await ctx.loop(items, async (loop) => {
          return loop.call('branch-b-item', loop.item)
        })

        return ctx.call('done', input)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['branch-a-item'].result).toMatchObject({ returnType: 'store' })
    expect(plan.nodes['branch-b-item'].result).toMatchObject({ returnType: 'memory' })
  })

  it('allows returning an earlier result while executing later side-effect steps', async () => {
    const workflow = defineWorkflow({
      name: 'stale-output-node-regression',
      async handler(input: { text: string }, ctx) {
        const result = await ctx.node('process', {
          function: 'process-text',
          input: 'run_input',
        })

        await ctx.call('wait-error')
        return result
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.output).toEqual({ from: 'process' })
    expect(plan.nodes.process.depends_on).toEqual([])
    expect(plan.nodes['wait-error'].depends_on).toEqual(['process'])
  })

  it('compiles partial object payloads with dynamic property refs', async () => {
    const workflow = defineWorkflow({
      name: 'partial-payload-refs',
      async handler(input: { text: string }, ctx) {
        const data1 = await ctx.call('get-values-1', input)
        const data2 = await ctx.call('get-values-2', input)

        return ctx.call('next', {
          static: 'true',
          el: data1.wichtig,
          data: {
            data1,
            data2,
          },
        })
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['next'].input).toEqual({
      from: 'run_input',
      value: {
        static: 'true',
        el: {
          $wf_ref: 'node:get-values-1',
          $wf_path: ['wichtig'],
        },
        data: {
          data1: {
            $wf_ref: 'node:get-values-1',
            $wf_path: [],
          },
          data2: {
            $wf_ref: 'node:get-values-2',
            $wf_path: [],
          },
        },
      },
    })
    expect(plan.nodes['next'].depends_on).toEqual(['get-values-2'])
  })

  it('compiles ctx.var into internal var set node and allows passing it to later calls', async () => {
    const workflow = defineWorkflow({
      name: 'ctx-var-flow',
      async handler(input: { text: string }, ctx) {
        const processed = await ctx.call('process', input)
        const cfg = await ctx.var('config', {
          active: true,
          resultValue: processed.value,
        })
        return ctx.call('final', cfg)
      },
    })

    const plan = await workflow.compile({ text: 'Hello' })

    expect(plan.nodes['var_config'].function).toMatchObject({ id: 'nworkflow::internal-var-set' })
    expect(plan.nodes['var_config'].input).toEqual({
      from: 'node:process',
      value: {
        key: 'config',
        value: {
          active: true,
          resultValue: {
            $wf_ref: 'node:process',
            $wf_path: ['value'],
          },
        },
      },
    })
    expect(plan.nodes['final'].input).toEqual({ from: 'node:var_config' })
    expect(plan.nodes['final'].depends_on).toEqual(['var_config'])
  })

  it('does not treat payload objects with label field as call options', async () => {
    const workflow = defineWorkflow({
      name: 'label-payload-regression',
      async handler(input: { text: string }, ctx) {
        const items = await ctx.call('e2e::make-items', input)
        return ctx.loop(items, async (loop) => {
          const loopItem = loop.item as any
          return loop.call('e2e::finalize-item', {
            id: loopItem.id,
            label: loopItem.text,
          })
        }, { mode: 'sequential' })
      },
    })

    const plan = await workflow.compile({ text: 'hello' })

    expect(plan.nodes['e2e::finalize-item'].label).toBeUndefined()
    expect(plan.nodes['e2e::finalize-item'].input).toEqual({
      from: 'run_input',
      value: {
        id: {
          $wf_ref: 'fanout_item',
          $wf_path: ['id'],
        },
        label: {
          $wf_ref: 'fanout_item',
          $wf_path: ['text'],
        },
      },
    })
  })

  it('maps workflow hooks from string and object specs into metadata', async () => {
    triggerMock.mockResolvedValue({ run_id: 'run_123' })

    const workflow = defineWorkflow({
      name: 'hook-spec-support',
      hooks: {
        onStart: {
          function: 'hook::start',
          input: { team: 'ops', priority: 'high' },
        },
        onError: 'hook::error',
      },
      async handler(input: { text: string }, ctx) {
        return ctx.call('process', input)
      },
    })

    await workflow.handler({ text: 'Hello' })

    expect(triggerMock).toHaveBeenCalledTimes(1)
    const payload = triggerMock.mock.calls[0]?.[0]?.payload
    expect(payload?.definition?.metadata?.hooks).toEqual({
      on_start: {
        function: 'hook::start',
        namespace: 'default',
        input: { team: 'ops', priority: 'high' },
      },
      on_error: {
        function: 'hook::error',
        namespace: 'default',
      },
    })
  })

  it('defaults hook namespace to configured workflows namespace', async () => {
    runtimeConfigMock.nvent.iii.namespace.default = 'default'
    runtimeConfigMock.nvent.iii.namespace.map.workflows = 'workflows'
    triggerMock.mockResolvedValue({ run_id: 'run_234' })

    const workflow = defineWorkflow({
      name: 'hook-namespace-default',
      hooks: {
        onStart: 'hook::start',
      },
      async handler(input: { text: string }, ctx) {
        return ctx.call('process', input)
      },
    })

    await workflow.handler({ text: 'Hello' })

    const payload = triggerMock.mock.calls[0]?.[0]?.payload
    expect(payload?.definition?.metadata?.hooks).toEqual({
      on_start: {
        function: 'hook::start',
        namespace: 'workflows',
      },
    })
  })

  it('keeps explicit hook namespace override', async () => {
    runtimeConfigMock.nvent.iii.namespace.map.workflows = 'workflows'
    triggerMock.mockResolvedValue({ run_id: 'run_345' })

    const workflow = defineWorkflow({
      name: 'hook-namespace-override',
      hooks: {
        onError: {
          function: 'hook::error',
          namespace: 'ops-alerts',
        },
      },
      async handler(input: { text: string }, ctx) {
        return ctx.call('process', input)
      },
    })

    await workflow.handler({ text: 'Hello' })

    const payload = triggerMock.mock.calls[0]?.[0]?.payload
    expect(payload?.definition?.metadata?.hooks).toEqual({
      on_error: {
        function: 'hook::error',
        namespace: 'ops-alerts',
      },
    })
  })

  it('rejects empty explicit hook namespace', async () => {
    triggerMock.mockResolvedValue({ run_id: 'run_456' })

    const workflow = defineWorkflow({
      name: 'hook-namespace-empty',
      hooks: {
        onDelete: {
          function: 'hook::delete',
          namespace: '   ',
        },
      },
      async handler(input: { text: string }, ctx) {
        return ctx.call('process', input)
      },
    })

    await expect(workflow.handler({ text: 'Hello' })).rejects.toThrow(/hook namespace must not be empty/)
  })

  it('compiles ctx.callWorkflow into a child_workflow node with auto-generated node id', async () => {
    const workflow = defineWorkflow({
      name: 'invoice-pipeline',
      async handler(input: { orderId: string }, ctx) {
        return ctx.callWorkflow('billing::generate-invoice', input)
      },
    })

    const plan = await workflow.compile({ orderId: 'o1' })
    const node = plan.nodes['billing::generate-invoice']

    expect(node.childWorkflow).toEqual({ workflow: 'billing::generate-invoice' })
    expect(node.function).toBeUndefined()
    expect(node.result).toEqual({ returnType: 'memory' })
  })

  it('compiles ctx.callWorkflow with an explicit node id and options', async () => {
    const workflow = defineWorkflow({
      name: 'invoice-pipeline-explicit',
      async handler(input: { orderId: string }, ctx) {
        const invoice = await ctx.callWorkflow('invoice', 'billing::generate-invoice', input)
        return ctx.callWorkflow('ship', 'logistics::dispatch-order', invoice, {
          result: { returnType: 'store' },
        })
      },
    })

    const plan = await workflow.compile({ orderId: 'o1' })

    expect(plan.nodes.invoice.childWorkflow).toEqual({ workflow: 'billing::generate-invoice' })
    expect(plan.nodes.ship.childWorkflow).toEqual({ workflow: 'logistics::dispatch-order' })
    expect(plan.nodes.ship.result).toEqual({ returnType: 'store' })
    expect(plan.nodes.ship.depends_on).toEqual(['invoice'])
  })

  it('forwards caller_session_id/notify from a wrapped ctx.callWorkflow trigger and unwraps the real input', async () => {
    triggerMock.mockResolvedValue({ run_id: 'run_child_1' })

    const workflow = defineWorkflow({
      name: 'billing::generate-invoice',
      async handler(input: { orderId: string }, ctx) {
        return ctx.call('process', input)
      },
    })

    await workflow.handler({
      _childWorkflow: {
        callerSessionId: 'wf_r_parent_invoice',
        notify: { function_id: 'nworkflow::child-completed' },
      },
      input: { orderId: 'o1' },
    } as any)

    const payload = triggerMock.mock.calls[0]?.[0]?.payload
    expect(payload.caller_session_id).toBe('wf_r_parent_invoice')
    expect(payload.notify).toEqual({ function_id: 'nworkflow::child-completed' })
    expect(payload.input).toEqual({ orderId: 'o1' })
  })

  it('does not add caller_session_id/notify for a plain top-level trigger', async () => {
    triggerMock.mockResolvedValue({ run_id: 'run_top_1' })

    const workflow = defineWorkflow({
      name: 'billing::generate-invoice-plain',
      async handler(input: { orderId: string }, ctx) {
        return ctx.call('process', input)
      },
    })

    await workflow.handler({ orderId: 'o1' })

    const payload = triggerMock.mock.calls[0]?.[0]?.payload
    expect(payload.caller_session_id).toBeUndefined()
    expect(payload.notify).toBeUndefined()
    expect(payload.input).toEqual({ orderId: 'o1' })
  })
})
