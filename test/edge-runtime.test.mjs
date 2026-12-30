import test from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { loadEdgeRuntime, createPoolRotator, createRotationGate } from '../lib/edge-runtime.js'

/**
 * Build a throwaway DSH-shaped installation:
 *   root/fake-dsh/package.json                    <- install anchor
 *   root/node_modules/undici/...                  <- fake undici
 *   root/node_modules/@deepseek-ai/dsh-http-proxy <- fake policy helper
 */
async function withFakeInstall (run) {
  const root = await fs.mkdtemp(join(tmpdir(), 'better-tips-edge-runtime-'))
  try {
    const dsh = join(root, 'fake-dsh')
    await fs.mkdir(dsh, { recursive: true })
    await fs.writeFile(join(dsh, 'package.json'), JSON.stringify({ name: '@deepseek-ai/dsh', version: '0.0.0-fixture' }))

    const undici = join(root, 'node_modules', 'undici')
    await fs.mkdir(join(undici, 'lib', 'core'), { recursive: true })
    await fs.writeFile(join(undici, 'package.json'), JSON.stringify({ name: 'undici', version: '0.0.0-fixture', main: 'index.js' }))
    await fs.writeFile(join(undici, 'lib', 'core', 'symbols.js'), "module.exports = { kClients: Symbol('clients') }\n")
    await fs.writeFile(join(undici, 'index.js'), [
      "const symbols = require('./lib/core/symbols.js')",
      'class Agent { constructor () { this[symbols.kClients] = new Map() } }',
      'class ProxyAgent {}',
      'class EnvHttpProxyAgent {}',
      'let current',
      'module.exports = {',
      '  Agent, ProxyAgent, EnvHttpProxyAgent,',
      '  getGlobalDispatcher: () => current,',
      '  setGlobalDispatcher: (value) => { current = value },',
      '}',
      '',
    ].join('\n'))

    const proxy = join(root, 'node_modules', '@deepseek-ai', 'dsh-http-proxy')
    await fs.mkdir(proxy, { recursive: true })
    await fs.writeFile(join(proxy, 'package.json'), JSON.stringify({
      name: '@deepseek-ai/dsh-http-proxy',
      version: '0.0.0-fixture',
      type: 'module',
      main: 'index.js',
    }))
    await fs.writeFile(join(proxy, 'index.js'), 'export async function createRouteDispatcher () { return { close () {} } }\n')

    await run({ root, anchor: join(dsh, 'package.json'), bin: join(dsh, 'bin.js') })
  } finally {
    await fs.rm(root, { recursive: true, force: true })
  }
}

test('loadEdgeRuntime prefers profileContext.installAnchor without DSH_INSTALL_DIR', async () => {
  await withFakeInstall(async ({ anchor }) => {
    const runtime = await loadEdgeRuntime({
      ctx: { get: (name) => name === 'profileContext' ? { installAnchor: anchor } : undefined },
      env: {},
      argv: ['node'],
    })
    assert.equal(runtime.anchor, anchor)
    assert.equal(runtime.origin, 'profileContext')
    assert.equal(typeof runtime.undici.Agent, 'function')
    assert.equal(typeof runtime.symbols.kClients, 'symbol')
    assert.equal(typeof runtime.proxy?.createRouteDispatcher, 'function')
    assert.equal(runtime.proxyError, undefined)
  })
})

test('loadEdgeRuntime falls back to argv[1] and DSH_INSTALL_DIR anchors', async () => {
  await withFakeInstall(async ({ root, anchor, bin }) => {
    const byArgv = await loadEdgeRuntime({ ctx: { get: () => undefined }, env: {}, argv: ['node', bin] })
    assert.equal(byArgv.anchor, bin)
    assert.equal(byArgv.origin, 'argv')

    const byEnv = await loadEdgeRuntime({ ctx: { get: () => undefined }, env: { DSH_INSTALL_DIR: join(root, 'fake-dsh') }, argv: ['node'] })
    assert.equal(byEnv.anchor, anchor)
    assert.equal(byEnv.origin, 'DSH_INSTALL_DIR')
  })
})

test('loadEdgeRuntime reports every failed anchor instead of returning a silent no-op', async () => {
  const empty = await fs.mkdtemp(join(tmpdir(), 'better-tips-edge-empty-'))
  try {
    await assert.rejects(
      loadEdgeRuntime({ ctx: { get: () => undefined }, env: {}, argv: ['node'], fallbackRoot: empty }),
      (error) => {
        assert.equal(error.code, 'EDGE_RUNTIME_UNAVAILABLE')
        assert.match(error.message, /plugin directory/)
        assert.equal(error.attempts.length, 1)
        return true
      },
    )
  } finally {
    await fs.rm(empty, { recursive: true, force: true })
  }
})

function fakeDispatcherRuntime () {
  const kClients = Symbol('clients')
  const state = { current: undefined, setCalls: [] }
  class Agent { constructor () { this[kClients] = new Map() } }
  class ProxyAgent {}
  class EnvHttpProxyAgent {}
  const undici = {
    Agent,
    ProxyAgent,
    EnvHttpProxyAgent,
    getGlobalDispatcher: () => state.current,
    setGlobalDispatcher: (value) => { state.setCalls.push(value); state.current = value },
  }
  return {
    runtime: { undici, symbols: { kClients }, proxy: undefined },
    undici,
    state,
    kClients,
    setCurrent: (value) => { state.current = value },
  }
}

test('origin reset removes only the target host pools and leaves the Agent and other origins intact', async () => {
  const fake = fakeDispatcherRuntime()
  const agent = new fake.undici.Agent()
  const pool = () => ({ closed: 0, destroyed: 0, async close () { this.closed++ }, destroy () { this.destroyed++ } })
  const main = pool()
  const http1 = pool()
  const other = pool()
  const clients = agent[fake.kClients]
  clients.set('https://api.deepseek.com', main)
  clients.set('https://api.deepseek.com#http1-only', http1)
  clients.set('https://other.example', other)
  fake.setCurrent(agent)
  const timers = []
  const rotate = createPoolRotator({
    runtime: fake.runtime,
    logger: { info () {}, warn () {} },
    env: {},
    closeDelayMs: 1234,
    setTimer: (fn, ms) => { timers.push({ fn, ms }); return { unref () {} } },
  })

  const result = await rotate({ host: 'api.deepseek.com', allowH2: true })
  assert.deepEqual(result, { rotated: true, mode: 'origin-reset', removed: 2 })
  assert.equal(fake.state.current, agent, 'the live dispatcher object must stay in place')
  assert.deepEqual([...clients.keys()], ['https://other.example'])
  await Promise.resolve()
  assert.equal(main.closed, 1)
  assert.equal(http1.closed, 1)
  assert.equal(other.closed, 0)
  assert.deepEqual(timers.map((entry) => entry.ms), [1234, 1234])
  assert.equal(fake.state.setCalls.length, 0, 'no global dispatcher swap')
})

test('origin reset with no matching pool reports success without touching other state', async () => {
  const fake = fakeDispatcherRuntime()
  const agent = new fake.undici.Agent()
  const other = { closed: 0, async close () { this.closed++ } }
  agent[fake.kClients].set('https://other.example', other)
  fake.setCurrent(agent)
  const rotate = createPoolRotator({
    runtime: fake.runtime,
    logger: { info () {}, warn () {} },
    env: {},
    setTimer: (fn) => { fn(); return { unref () {} } },
  })
  const result = await rotate({ host: 'api.deepseek.com' })
  assert.deepEqual(result, { rotated: true, mode: 'origin-reset', removed: 0 })
  assert.equal(other.closed, 0)
  assert.equal(fake.state.current, agent)
})

test('fallback rebuild uses createRouteDispatcher with the current proxy environment and allowH2', async () => {
  const fake = fakeDispatcherRuntime()
  const previous = { closed: 0, close () { this.closed++ } }
  const fresh = { token: 'fresh-policy-dispatcher' }
  fake.setCurrent(previous)
  const calls = []
  fake.runtime.proxy = {
    createRouteDispatcher: async (env, options) => {
      calls.push({ env, options })
      return fresh
    },
  }
  const timers = []
  const rotate = createPoolRotator({
    runtime: fake.runtime,
    logger: { info () {}, warn () {} },
    env: { http_proxy: 'http://127.0.0.1:7890', no_proxy: 'deepseek.com' },
    closeDelayMs: 50,
    setTimer: (fn, ms) => { timers.push({ fn, ms }); return { unref () {} } },
  })

  const result = await rotate({ host: 'api.deepseek.com', allowH2: true })
  assert.deepEqual(result, { rotated: true, mode: 'dispatcher-rebuild' })
  assert.equal(fake.state.current, fresh)
  assert.equal(calls.length, 1)
  assert.deepEqual(calls[0].options, { allowH2: true })
  assert.deepEqual(calls[0].env.get('http_proxy'), { value: 'http://127.0.0.1:7890' })
  assert.deepEqual(calls[0].env.get('no_proxy'), { value: 'deepseek.com' })
  assert.equal(calls[0].env.get('missing'), undefined)
  assert.equal(timers.length, 1)
  assert.equal(timers[0].ms, 50)
  timers[0].fn()
  assert.equal(previous.closed, 1)
})

test('proxy dispatchers are skipped and unavailable/error paths return explicit reasons', async () => {
  const fake = fakeDispatcherRuntime()
  let rebuilt = 0
  fake.runtime.proxy = { createRouteDispatcher: async () => { rebuilt++; return {} } }
  fake.setCurrent(new fake.undici.ProxyAgent())
  let rotate = createPoolRotator({ runtime: fake.runtime, logger: { info () {}, warn () {} }, env: {} })
  let result = await rotate({ host: 'api.deepseek.com' })
  assert.equal(result.rotated, false)
  assert.equal(result.mode, 'proxy-guard')
  assert.equal(rebuilt, 0)

  fake.setCurrent({ close () {} })
  fake.runtime.proxy = undefined
  rotate = createPoolRotator({ runtime: fake.runtime, logger: { info () {}, warn () {} }, env: {} })
  result = await rotate({ host: 'api.deepseek.com' })
  assert.equal(result.rotated, false)
  assert.equal(result.mode, 'unavailable')
  assert.match(result.reason, /not an inspectable undici Agent/)

  const broken = { close () {} }
  fake.setCurrent(broken)
  fake.runtime.proxy = { createRouteDispatcher: async () => { throw new Error('fixture rebuild failed') } }
  rotate = createPoolRotator({ runtime: fake.runtime, logger: { info () {}, warn () {} }, env: {} })
  result = await rotate({ host: 'api.deepseek.com' })
  assert.equal(result.rotated, false)
  assert.equal(result.mode, 'rotation-error')
  assert.match(result.reason, /fixture rebuild failed/)
  assert.equal(fake.state.current, broken)
})

test('rotation gate retries after a failed rotation but not after a successful one', () => {
  const gate = createRotationGate({ limit: 2 })
  assert.equal(gate.shouldRotate('api.deepseek.com', '203.0.113.9', true), true)
  assert.equal(gate.shouldRotate('api.deepseek.com', '203.0.113.9', false), true, 'no previous result yet')

  gate.record('api.deepseek.com', '203.0.113.9', false)
  assert.equal(gate.shouldRotate('api.deepseek.com', '203.0.113.9', false), true, 'failed rotation must be retried')

  gate.record('api.deepseek.com', '203.0.113.9', true)
  assert.equal(gate.shouldRotate('api.deepseek.com', '203.0.113.9', false), false, 'successful rotation avoids churn')
  assert.equal(gate.shouldRotate('api.deepseek.com', '203.0.113.9', true), true, 'a new block always rotates')

  gate.record('api.deepseek.com', '203.0.113.10', false)
  gate.record('api.deepseek.com', '203.0.113.11', false)
  assert.equal(gate.shouldRotate('api.deepseek.com', '203.0.113.9', false), true, 'evicted entries fail open')
})
