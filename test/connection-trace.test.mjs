import test from 'node:test'
import assert from 'node:assert/strict'
import { channel } from 'node:diagnostics_channel'
import { installFetchDiagnostics } from '../lib/fetch-diagnostics.js'

function socketError () {
  const error = new Error('other side closed')
  error.name = 'SocketError'
  error.code = 'UND_ERR_SOCKET'
  error.socket = {
    remoteAddress: '203.0.113.7',
    remotePort: 443,
    localAddress: '192.0.2.5',
    localPort: 51234,
    remoteFamily: 'IPv4',
  }
  return error
}

async function withDiagnostics (run) {
  const original = globalThis.fetch
  const diagnostics = installFetchDiagnostics({})
  try {
    return await run(diagnostics)
  } finally {
    diagnostics.uninstall()
    globalThis.fetch = original
  }
}

test('a transport failure carries the peer address, reuse flag and failing phase', async () => {
  await withDiagnostics(async (diagnostics) => {
    const request = { origin: 'https://api.deepseek.com', path: '/anthropic/v1/messages?x=1', method: 'POST', body: {} }
    const socket = { remoteAddress: '203.0.113.7', remotePort: 443, localAddress: '192.0.2.5', localPort: 51234 }
    await diagnostics.run({ attemptId: 'a1', sessionId: 's1', provider: 'deepseek-official' }, async () => {
      channel('undici:request:create').publish({ request })
      channel('undici:client:sendHeaders').publish({ request, socket })
      channel('undici:request:bodySent').publish({ request })
      channel('undici:request:error').publish({ request, error: socketError() })
    })

    const records = diagnostics.recordsFor('a1')
    assert.equal(records.length, 1)
    const [record] = records
    assert.equal(record.phase, 'awaiting-headers')
    assert.equal(record.connection.remoteAddress, '203.0.113.7')
    assert.equal(record.connection.remotePort, 443)
    assert.equal(record.connection.localAddress, '192.0.2.5')
    assert.equal(record.connection.reused, false)
    assert.equal(record.method, 'POST')
    assert.equal(record.path, '/anthropic/v1/messages')
    assert.equal(record.error.code, 'UND_ERR_SOCKET')
    assert.equal(record.error.socket.remoteAddress, '203.0.113.7')
    assert.ok(record.timing.startedAt <= record.timing.failedAt)
  })
})

test('a second request on the same socket is marked as reused', async () => {
  await withDiagnostics(async (diagnostics) => {
    const socket = { remoteAddress: '198.51.100.9', remotePort: 443 }
    for (const attemptId of ['first', 'second']) {
      const request = { origin: 'https://api.deepseek.com', path: '/anthropic/v1/messages', method: 'POST', body: {} }
      await diagnostics.run({ attemptId, sessionId: 's1', provider: 'deepseek-official' }, async () => {
        channel('undici:request:create').publish({ request })
        channel('undici:client:sendHeaders').publish({ request, socket })
        channel('undici:request:bodySent').publish({ request })
        channel('undici:request:error').publish({ request, error: socketError() })
      })
    }
    assert.equal(diagnostics.recordsFor('first')[0].connection.reused, false)
    assert.equal(diagnostics.recordsFor('second')[0].connection.reused, true)
  })
})

test('a failure before headers were sent is attributed to the connect phase', async () => {
  await withDiagnostics(async (diagnostics) => {
    const request = { origin: 'https://api.deepseek.com', path: '/anthropic/v1/messages', method: 'POST', body: {} }
    await diagnostics.run({ attemptId: 'a2', sessionId: 's1', provider: 'deepseek-official' }, async () => {
      channel('undici:request:create').publish({ request })
      channel('undici:request:error').publish({ request, error: socketError() })
    })
    const [record] = diagnostics.recordsFor('a2')
    assert.equal(record.phase, 'connect')
    assert.equal(record.connection, undefined)
  })
})

test('a failure after headers but before the body was fully sent is an upload failure', async () => {
  await withDiagnostics(async (diagnostics) => {
    const request = { origin: 'https://api.deepseek.com', path: '/anthropic/v1/messages', method: 'POST', body: {} }
    const socket = { remoteAddress: '203.0.113.8', remotePort: 443 }
    await diagnostics.run({ attemptId: 'a3', sessionId: 's1', provider: 'deepseek-official' }, async () => {
      channel('undici:request:create').publish({ request })
      channel('undici:client:sendHeaders').publish({ request, socket })
      channel('undici:request:bodyChunkSent').publish({ request, chunk: { byteLength: 1024 } })
      channel('undici:request:error').publish({ request, error: socketError() })
    })
    const [record] = diagnostics.recordsFor('a3')
    assert.equal(record.phase, 'upload')
    assert.equal(record.requestBytes, 1024)
  })
})
