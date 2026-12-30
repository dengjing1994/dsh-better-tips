/**
 * Runtime lookup and connection-pool reset for edge-node IP rotation.
 *
 * The selector in `edge-ip.js` only changes what `dns.lookup` answers for the
 * next NEW connection. A live undici Agent keeps one connection pool per
 * origin, so a poisoned HTTP/2 session keeps serving retries unless that pool
 * is removed from the Agent first.
 *
 * DSH 0.4 installs its own policy-aware `undici.Agent` as the global
 * dispatcher. Its public surface has no per-origin reset (`close()` and
 * `destroy()` affect every origin), but the Agent's `[kClients]` Map can be
 * edited directly:
 *   - remove the target origin (and its `#http1-only` variant) from the Map;
 *   - retire the removed pool gracefully;
 *   - the next request for that origin makes the SAME Agent call its factory
 *     again, creating a fresh pool and therefore a fresh `dns.lookup`.
 *
 * Other origins, their pools, and DSH's proxy policy are untouched. If the
 * live dispatcher is not an inspectable undici Agent, the rotator falls back
 * to rebuilding a policy-aware dispatcher through `@deepseek-ai/dsh-http-proxy`
 * instead of replacing it with a bare Agent that would bypass the proxy.
 *
 * `kClients` is an undici internal symbol. DSH pins the exact undici copy this
 * plugin loads from the installation anchor, and every access is guarded by a
 * structure check plus the policy-aware fallback.
 *
 * @module dsh-better-tips/edge-runtime
 */

import { createRequire } from 'node:module'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'

const DEFAULT_CLOSE_DELAY_MS = 5 * 60 * 1000

/**
 * Candidate module-resolution anchors, most authoritative first.
 *
 * The profile context carries the absolute `package.json` path of the DSH
 * installation that owns this Host. `argv[1]` is the CLI entry for launches
 * without a profile, and `DSH_INSTALL_DIR` is kept only as a last-resort hint:
 * DSH injects it into model shell executions, not into the Host process.
 *
 * @param {{
 *   ctx?: object,
 *   env?: Record<string, string | undefined>,
 *   argv?: string[],
 *   fallbackRoot?: string,
 * }} options
 * @returns {{ anchor: string, origin: string }[]}
 */
export function installAnchors ({ ctx, env = process.env, argv = process.argv, fallbackRoot } = {}) {
  const anchors = []
  const seen = new Set()
  const add = (value, origin) => {
    if (typeof value !== 'string' || value.trim() === '') return
    const anchor = resolve(value)
    if (seen.has(anchor)) return
    seen.add(anchor)
    anchors.push({ anchor, origin })
  }
  try {
    const profile = ctx?.get?.('profileContext')
    if (profile !== undefined && profile !== null) add(profile.installAnchor, 'profileContext')
  } catch {
    // A context without a profile service is normal outside a mounted profile.
  }
  if (Array.isArray(argv) && typeof argv[1] === 'string' && argv[1] !== '') add(argv[1], 'argv')
  if (env !== undefined && env !== null && typeof env.DSH_INSTALL_DIR === 'string' && env.DSH_INSTALL_DIR !== '') {
    add(join(env.DSH_INSTALL_DIR, 'package.json'), 'DSH_INSTALL_DIR')
  }
  if (typeof fallbackRoot === 'string' && fallbackRoot !== '') add(join(fallbackRoot, 'package.json'), 'plugin directory')
  return anchors
}

/**
 * Load the DSH installation's own undici (and symbol table) plus, when
 * present, the DSH proxy helper used by the rebuild fallback.
 *
 * @param {{
 *   ctx?: object,
 *   env?: Record<string, string | undefined>,
 *   argv?: string[],
 *   fallbackRoot?: string,
 *   importModule?: (url: string) => Promise<object>,
 * }} options
 * @returns {Promise<{
 *   anchor: string,
 *   origin: string,
 *   undici: object,
 *   symbols: { kClients: symbol },
 *   proxy?: object,
 *   proxyError?: string,
 * }>}
 */
export async function loadEdgeRuntime ({
  ctx,
  env = process.env,
  argv = process.argv,
  fallbackRoot,
  importModule = (url) => import(url),
} = {}) {
  const anchors = installAnchors({ ctx, env, argv, fallbackRoot })
  const attempts = []
  for (const { anchor, origin } of anchors) {
    try {
      const require = createRequire(anchor)
      const undici = require('undici')
      if (typeof undici?.Agent !== 'function'
        || typeof undici.getGlobalDispatcher !== 'function'
        || typeof undici.setGlobalDispatcher !== 'function') {
        throw new Error('resolved undici does not expose the Agent/dispatcher API')
      }
      const symbols = require('undici/lib/core/symbols.js')
      if (typeof symbols?.kClients !== 'symbol') throw new Error('resolved undici does not expose kClients')
      let proxy
      let proxyError
      try {
        const proxyEntry = require.resolve('@deepseek-ai/dsh-http-proxy')
        proxy = await importModule(pathToFileURL(proxyEntry).href)
      } catch (error) {
        proxyError = String(error?.message ?? error)
      }
      return {
        anchor,
        origin,
        undici,
        symbols,
        ...(proxy === undefined ? {} : { proxy }),
        ...(proxyError === undefined ? {} : { proxyError }),
      }
    } catch (error) {
      attempts.push({ anchor, origin, code: error?.code, message: String(error?.message ?? error) })
    }
  }
  const detail = attempts.length === 0
    ? 'no installation anchor was available'
    : attempts.map((attempt) => `${attempt.origin} ${attempt.anchor}: ${attempt.code ?? attempt.message}`).join('; ')
  const error = new Error(`no usable DSH undici installation found (${detail})`)
  error.code = 'EDGE_RUNTIME_UNAVAILABLE'
  error.attempts = attempts
  throw error
}

/**
 * EnvLookup adapter for `@deepseek-ai/dsh-http-proxy`'s createRouteDispatcher.
 * DSH publishes its resolved proxy policy into process.env at startup, so the
 * current environment reconstructs the same direct/proxied routing.
 *
 * @param {Record<string, string | undefined>} env
 * @returns {{ get: (name: string) => { value: string } | undefined }}
 */
export function processEnvLookup (env = process.env) {
  return {
    get (name) {
      const value = env[name]
      return typeof value === 'string' ? { value } : undefined
    },
  }
}

/**
 * Decide whether a failure attributed to a blocked IP should try to reset the
 * connection pool again. A first block always rotates; an already-blocked IP
 * only retries when the previous rotation for that same host|ip did not
 * succeed, avoiding a full pool churn on every retry after a successful reset.
 *
 * @param {{ limit?: number }} [options]
 */
export function createRotationGate ({ limit = 256 } = {}) {
  const results = new Map()
  const keyOf = (host, ip) => `${host}|${ip}`
  return {
    shouldRotate (host, ip, newlyBlocked) {
      if (newlyBlocked === true) return true
      return results.get(keyOf(host, ip))?.rotated !== true
    },
    record (host, ip, rotated) {
      const key = keyOf(host, ip)
      results.delete(key)
      results.set(key, { rotated: rotated === true })
      while (results.size > limit) {
        const oldest = results.keys().next()
        if (oldest.done === true) break
        results.delete(oldest.value)
      }
    },
  }
}

/**
 * Gracefully retire a pool removed from the Agent. New requests can no longer
 * reach it; in-flight requests finish before close() settles. A delayed
 * destroy is a bounded backstop for a request that never settles.
 *
 * @param {object} client
 * @param {number} closeDelayMs
 * @param {typeof setTimeout} setTimer
 */
function retireClient (client, closeDelayMs, setTimer) {
  let timer
  try {
    const closing = Promise.resolve(client.close()).catch(() => {})
    closing.finally(() => { if (timer !== undefined) clearTimeout(timer) })
    timer = setTimer(() => {
      try { client.destroy?.() } catch {}
    }, closeDelayMs)
    timer?.unref?.()
  } catch {
    try { client.destroy?.() } catch {}
  }
}

/**
 * Build the rotation action for one failed request.
 *
 * @param {{
 *   runtime: object,
 *   logger?: { info?: Function, warn?: Function },
 *   env?: Record<string, string | undefined>,
 *   closeDelayMs?: number,
 *   setTimer?: typeof setTimeout,
 * }} options
 */
export function createPoolRotator ({
  runtime,
  logger,
  env = process.env,
  closeDelayMs = DEFAULT_CLOSE_DELAY_MS,
  setTimer = setTimeout,
} = {}) {
  if (runtime === undefined || runtime === null) {
    return async () => ({ rotated: false, mode: 'unavailable', reason: 'edge runtime is unavailable' })
  }
  const { undici, symbols, proxy } = runtime
  const { Agent, ProxyAgent, EnvHttpProxyAgent, getGlobalDispatcher, setGlobalDispatcher } = undici ?? {}
  if (typeof getGlobalDispatcher !== 'function' || typeof setGlobalDispatcher !== 'function') {
    return async () => ({ rotated: false, mode: 'unavailable', reason: 'undici dispatcher API is unavailable' })
  }
  const isProxy = (dispatcher) => (
    (typeof ProxyAgent === 'function' && dispatcher instanceof ProxyAgent) ||
    (typeof EnvHttpProxyAgent === 'function' && dispatcher instanceof EnvHttpProxyAgent)
  )

  return async function rotatePool ({ host, allowH2 } = {}) {
    try {
      const previous = getGlobalDispatcher()
      if (previous !== undefined && isProxy(previous)) {
        logger?.info?.('better-tips: edge-ip pool rotation skipped; the active dispatcher is a proxy agent')
        return { rotated: false, mode: 'proxy-guard', reason: 'the active dispatcher is a proxy agent' }
      }

      // Primary path: reset only this origin's pool inside DSH's existing Agent.
      if (typeof Agent === 'function' && previous instanceof Agent
        && symbols !== undefined && symbols !== null && symbols.kClients !== undefined
        && typeof host === 'string' && host !== '') {
        const clients = previous[symbols.kClients]
        if (clients instanceof Map) {
          let origin
          try { origin = new URL(`https://${host}`).origin } catch { origin = undefined }
          if (origin !== undefined) {
            const removed = []
            for (const [key, client] of [...clients]) {
              if (key === origin || key === `${origin}#http1-only`) {
                if (clients.delete(key)) removed.push(client)
              }
            }
            for (const client of removed) retireClient(client, closeDelayMs, setTimer)
            logger?.info?.('better-tips: edge-ip origin pool reset for %s (%d pool(s))', host, removed.length)
            return { rotated: true, mode: 'origin-reset', removed: removed.length }
          }
        }
      }

      // Fallback: rebuild a dispatcher that keeps DSH's current proxy policy.
      // A bare new Agent() would silently drop that policy for other origins.
      if (typeof proxy?.createRouteDispatcher !== 'function') {
        const reason = 'the active dispatcher is not an inspectable undici Agent, and @deepseek-ai/dsh-http-proxy is unavailable'
        logger?.warn?.('better-tips: edge-ip pool rotation unavailable: %s', reason)
        return { rotated: false, mode: 'unavailable', reason }
      }
      const fresh = await proxy.createRouteDispatcher(
        processEnvLookup(env),
        allowH2 === true ? { allowH2: true } : {},
      )
      if (fresh === undefined || fresh === null) throw new Error('createRouteDispatcher returned no dispatcher')
      setGlobalDispatcher(fresh)
      if (previous !== undefined && previous !== fresh && typeof previous.close === 'function') {
        // Concurrent requests may still be draining the old pools.
        const timer = setTimer(() => { try { previous.close() } catch {} }, closeDelayMs)
        timer?.unref?.()
      }
      logger?.info?.('better-tips: connection pool rebuilt with the active proxy policy (allowH2=%s)', allowH2 === true)
      return { rotated: true, mode: 'dispatcher-rebuild' }
    } catch (error) {
      const reason = String(error?.message ?? error)
      logger?.warn?.('better-tips: could not reset the edge-ip connection pool: %o', error)
      return { rotated: false, mode: 'rotation-error', reason }
    }
  }
}
