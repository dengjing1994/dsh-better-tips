import test from 'node:test'
import assert from 'node:assert/strict'
import dns from 'node:dns'
import { createEdgeSelector, classifyFailure } from '../lib/edge-ip.js'

const HOST = 'api.deepseek.com'
const FAKE = '203.0.113.9' // 原始解析器的返回值，用来识别「已交还原函数」

/** 替换 dns.lookup 作为「原函数」，记录是否被调用。必须在 install() 之前装。 */
function stubFallback () {
  const calls = []
  const saved = dns.lookup
  dns.lookup = function (hostname, options, callback) {
    if (typeof options === 'function') { callback = options; options = {} }
    calls.push(hostname)
    const all = options?.all === true
    process.nextTick(() => callback(null, all ? [{ address: FAKE, family: 4 }] : FAKE, all ? undefined : 4))
  }
  return { calls, restore () { dns.lookup = saved } }
}

function lookup (host, options = {}) {
  return new Promise((resolve, reject) => {
    dns.lookup(host, options, (error, address, family) => {
      if (error) reject(error)
      else resolve({ address, family })
    })
  })
}

function harness (resolve) {
  const fallback = stubFallback()
  let now = 1_000_000
  const logs = []
  const selector = createEdgeSelector({
    hosts: [HOST],
    blockMs: 60_000,
    resolve,
    clock: () => now,
    log: (message, fields) => logs.push({ message, fields }),
  })
  selector.install()
  return {
    selector,
    fallback,
    logs,
    advance (ms) { now += ms },
    cleanup () { selector.uninstall(); fallback.restore() },
  }
}

test('候选池按顺序返回，all:true 返回数组', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    assert.deepEqual((await lookup(HOST, { all: true })).address, [{ address: '10.0.0.1', family: 4 }])
    assert.equal((await lookup(HOST)).address, '10.0.0.1')
    assert.equal(h.fallback.calls.length, 0, '不该交还原函数')
  } finally { h.cleanup() }
})

test('reportFailure 拉黑后，下一次解析换到另一台', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    assert.equal((await lookup(HOST)).address, '10.0.0.1')

    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'ERR_SSL_SSL/TLS_ALERT_BAD_RECORD_MAC' }), true)
    assert.equal((await lookup(HOST)).address, '10.0.0.2', '应自动换到第二台')

    assert.equal(h.selector.reportFailure({ host: 'other.example', ip: '10.0.0.1' }), false, '未登记的域名不处理')
  } finally { h.cleanup() }
})

test('拉黑会触发重新解析，新 IP 进入候选池', async () => {
  let served = ['10.0.0.1', '10.0.0.2']
  const h = harness(async () => served)
  try {
    await h.selector.refresh(HOST)
    assert.equal((await lookup(HOST)).address, '10.0.0.1')

    served = ['10.0.0.7', '10.0.0.1', '10.0.0.2'] // 解析器给出一个新节点
    h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' })
    await h.selector.refresh(HOST) // 等这一轮刷新落地

    assert.equal((await lookup(HOST)).address, '10.0.0.7', '应优先用新出现且健康的节点')
    assert.deepEqual(h.selector.snapshot()[HOST].map((item) => [item.ip, item.blocked]), [
      ['10.0.0.7', false], ['10.0.0.1', true], ['10.0.0.2', false],
    ])
  } finally { h.cleanup() }
})

test('全部拉黑时选最早解封的，不硬失败', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' })
    h.advance(1000)
    h.selector.reportFailure({ host: HOST, ip: '10.0.0.2', code: 'BAD_RECORD_MAC' })
    assert.equal((await lookup(HOST)).address, '10.0.0.1', '先被封的应更早解封')
    assert.equal(h.fallback.calls.length, 0)
  } finally { h.cleanup() }
})

test('全部拉黑时按实际解封时间排序，而不是沿用候选池顺序', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    // Block the second pool entry first so it is the one that unblocks first.
    h.selector.reportFailure({ host: HOST, ip: '10.0.0.2', code: 'BAD_RECORD_MAC' })
    h.advance(1000)
    h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' })
    assert.equal((await lookup(HOST)).address, '10.0.0.2', '后封的节点更早解封，应优先选它')
  } finally { h.cleanup() }
})

test('拉黑过期后自动解封', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' })
    assert.equal((await lookup(HOST)).address, '10.0.0.2')
    h.advance(60_001)
    assert.equal((await lookup(HOST)).address, '10.0.0.1', '过期后应恢复优先级')
  } finally { h.cleanup() }
})

test('未登记的域名原样交给原函数', async () => {
  const h = harness(async () => ['10.0.0.1'])
  try {
    await h.selector.refresh(HOST)
    assert.equal((await lookup('example.com')).address, FAKE)
    assert.deepEqual(h.fallback.calls, ['example.com'])
  } finally { h.cleanup() }
})

test('候选池为空时 fail-open，交还原函数', async () => {
  const h = harness(async () => [])
  try {
    await h.selector.refresh(HOST)
    assert.equal((await lookup(HOST)).address, FAKE)
    assert.equal(h.fallback.calls.length, 1)
  } finally { h.cleanup() }
})

test('解析失败时不破坏原有行为', async () => {
  const h = harness(async () => { throw new Error('EAI_AGAIN') })
  try {
    await h.selector.refresh(HOST)
    assert.equal((await lookup(HOST)).address, FAKE)
    assert.ok(h.logs.some((entry) => entry.message.includes('refresh failed')))
  } finally { h.cleanup() }
})

test('uninstall 完整还原 dns.lookup', async () => {
  const h = harness(async () => ['10.0.0.1'])
  await h.selector.refresh(HOST)
  h.selector.uninstall()
  try {
    assert.equal((await lookup(HOST)).address, FAKE, '还原后应走原函数')
    assert.equal(h.fallback.calls.length, 1)
  } finally { h.fallback.restore() }
})

test('错误分类：确定性 / 瞬时 / 绝不拉黑 / 未知', () => {
  assert.equal(classifyFailure('ERR_SSL_SSL/TLS_ALERT_BAD_RECORD_MAC'), 'deterministic')
  assert.equal(classifyFailure('BAD_RECORD_MAC'), 'deterministic')
  assert.equal(classifyFailure('ECONNREFUSED'), 'deterministic')
  assert.equal(classifyFailure('ERR_TLS_CERT_ALTNAME_INVALID'), 'deterministic')

  assert.equal(classifyFailure('ECONNRESET'), 'transient')
  assert.equal(classifyFailure('EPIPE'), 'transient')
  assert.equal(classifyFailure('UND_ERR_CONNECT_TIMEOUT'), 'transient')

  assert.equal(classifyFailure('ERR_HTTP2_INVALID_SESSION'), 'never')
  assert.equal(classifyFailure('ERR_HTTP2_STREAM_ERROR'), 'never')
  assert.equal(classifyFailure('ENOTFOUND'), 'never')
  assert.equal(classifyFailure('UND_ERR_DESTROYED'), 'never')

  assert.equal(classifyFailure('SOMETHING_UNKNOWN'), 'unknown')
  assert.equal(classifyFailure(''), 'unknown')
})

test('INVALID_SESSION 这类次生错误不会拉黑任何 IP', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'ERR_HTTP2_INVALID_SESSION' }), false)
    assert.equal((await lookup(HOST)).address, '10.0.0.1', '仍然优先用第一台')
    assert.equal(h.selector.snapshot()[HOST][0].blocks, 0)
  } finally { h.cleanup() }
})

test('瞬时错误要连续 3 次才拉黑', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'ECONNRESET' }), false)
    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'ECONNRESET' }), false)
    assert.equal((await lookup(HOST)).address, '10.0.0.1', '未达阈值前不换')

    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'ECONNRESET' }), true)
    assert.equal((await lookup(HOST)).address, '10.0.0.2', '达到阈值后换')
  } finally { h.cleanup() }
})

test('重复拉黑时封禁时长指数退避', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' }), true)
    assert.equal(h.selector.snapshot()[HOST][0].blocks, 1, '第一次封禁 60s')

    h.advance(60_001)
    assert.equal((await lookup(HOST)).address, '10.0.0.1', '60s 后解封')

    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' }), true)
    assert.equal(h.selector.snapshot()[HOST][0].blocks, 2, '第二次封禁应为 120s')

    h.advance(60_000)
    assert.equal(h.selector.snapshot()[HOST][0].blocked, true, '60s 时仍在封禁中')
    assert.equal((await lookup(HOST)).address, '10.0.0.2')

    h.advance(60_001)
    assert.equal((await lookup(HOST)).address, '10.0.0.1', '累计 120s 后解封')
  } finally { h.cleanup() }
})

test('久未复发时退避级别归零', async () => {
  const h = harness(async () => ['10.0.0.1', '10.0.0.2'])
  try {
    await h.selector.refresh(HOST)
    assert.equal(h.selector.reportFailure({ host: HOST, ip: '10.0.0.1', code: 'BAD_RECORD_MAC' }), true)
    assert.equal(h.selector.snapshot()[HOST][0].blocks, 1)

    h.advance(6 * 60 * 60 * 1000 + 60_001) // 超过衰减窗口
    await lookup(HOST)                     // 触发解封 + 衰减
    assert.equal(h.selector.snapshot()[HOST][0].blocks, 0, '退避级别应归零')
  } finally { h.cleanup() }
})

test('自定义 shouldBlock 可覆盖默认策略', async () => {
  const fallback = stubFallback()
  let now = 1_000_000
  const selector = createEdgeSelector({
    hosts: [HOST],
    blockMs: 60_000,
    resolve: async () => ['10.0.0.2', '10.0.0.1'],
    clock: () => now,
    log: () => {},
    shouldBlock: ({ code }) => code === 'MY_OWN_FAULT',
  })
  selector.install()
  try {
    await selector.refresh(HOST)
    assert.equal(selector.reportFailure({ host: HOST, ip: '10.0.0.2', code: 'BAD_RECORD_MAC' }), false, '默认确定性错误在这里不被采纳')
    assert.equal(selector.reportFailure({ host: HOST, ip: '10.0.0.2', code: 'MY_OWN_FAULT' }), true)
    assert.equal((await lookup(HOST)).address, '10.0.0.1')
  } finally { selector.uninstall(); fallback.restore() }
})

test('刷新是合并不是替换：新答案在前，旧地址保留', async () => {
  // 启动瞬间只有部分解析器应答时，替换会让池子永久残缺（实测遗漏过系统解析器那组）
  let served = ['10.0.0.1', '10.0.0.2']
  const h = harness(async () => served)
  try {
    await h.selector.refresh(HOST)
    assert.deepEqual(h.selector.snapshot()[HOST].map((item) => item.ip), ['10.0.0.1', '10.0.0.2'])

    served = ['10.0.0.3']
    await h.selector.refresh(HOST)
    assert.deepEqual(h.selector.snapshot()[HOST].map((item) => item.ip), ['10.0.0.3', '10.0.0.1', '10.0.0.2'],
      '新答案优先，旧的保留在后')

    served = ['10.0.0.3', '10.0.0.1']
    await h.selector.refresh(HOST)
    assert.deepEqual(h.selector.snapshot()[HOST].map((item) => item.ip), ['10.0.0.3', '10.0.0.1', '10.0.0.2'],
      '顺序随新答案调整，且不产生重复')
  } finally { h.cleanup() }
})
