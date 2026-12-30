/**
 * Edge-node IP health table for `dsh-better-tips`.
 *
 * Why this exists: one edge IP (115.150.39.67) answers
 * `ERR_SSL_SSL/TLS_ALERT_BAD_RECORD_MAC` for every request whose body passes
 * roughly 256 KiB, while its siblings serve the same request normally. DNS
 * round-robin keeps handing that address back, so every bounded retry lands on
 * the same broken node and the whole retry budget burns for nothing.
 *
 * The fix needs three parts, and skipping any one of them makes the other two
 * useless:
 *   1. attribution — the caller knows the failing request's `remoteAddress` and
 *      passes it to `reportFailure()`;
 *   2. refresh     — blacklist that address and re-resolve immediately with
 *      `dns.resolve4`, bypassing the `getaddrinfo` cache. Waiting for the TTL
 *      is pointless: a retry happens within a second, and a node that only
 *      breaks large uploads never fails a health probe, so the GSLB will never
 *      withdraw it on its own;
 *   3. selection   — override `dns.lookup` for the registered hosts only and
 *      hand back the first address that is neither blacklisted nor stale.
 *
 * Note: replacing the address is not enough on its own. undici keeps a
 * destroyed HTTP/2 session in its pool and keeps serving it
 * (`ERR_HTTP2_INVALID_SESSION`, 1-4 ms, no new connection, so `dns.lookup` is
 * never called again). The host half therefore also has to reset the
 * connection pool — see `rotatePool()` in `index.js`.
 *
 * Safety boundaries:
 *   - only registered hosts change; every other resolution goes to the
 *     original function untouched;
 *   - an empty pool or a failed lookup fails open, never worse than before;
 *   - when every address is blacklisted, the one that unblocks soonest wins
 *     instead of a hard failure;
 *   - `uninstall()` restores `dns.lookup` exactly.
 *
 * undici calls `dns.lookup` with `options.all === true` and expects an array;
 * returning a string there yields `ERR_INVALID_IP_ADDRESS` (measured).
 *
 * @module dsh-better-tips/edge-ip
 */

import dns from 'node:dns'
import { Resolver } from 'node:dns/promises'

const DEFAULT_BLOCK_MS = 10 * 60 * 1000
const DEFAULT_MAX_BLOCK_MS = 60 * 60 * 1000
const DEFAULT_TRANSIENT_THRESHOLD = 3
/** 距上次拉黑超过这么久，退避级别归零（避免一台节点因历史问题被永久重罚）。 */
const DEFAULT_DECAY_MS = 6 * 60 * 60 * 1000

/** 确定性：该 IP 自身有问题，一次即可拉黑。 */
const DETERMINISTIC = /BAD_RECORD_MAC|ERR_SSL_SSL\/TLS_ALERT|ERR_TLS_CERT|UNABLE_TO_VERIFY|SELF_SIGNED_CERT|ERR_SSL_WRONG_VERSION|ECONNREFUSED|ENETUNREACH|EHOSTUNREACH/i
/** 绝不能拉黑：与 IP 无关，或是连接池中毒的次生错误。 */
const NEVER_BLOCK = /ERR_HTTP2_INVALID_SESSION|ERR_HTTP2_STREAM_ERROR|NGHTTP2_|UND_ERR_DESTROYED|ENOTFOUND|EAI_AGAIN/i
/** 瞬时：单次不足以定罪，累计到阈值才拉黑。 */
const TRANSIENT = /ECONNRESET|EPIPE|UND_ERR_SOCKET|UND_ERR_CONNECT_TIMEOUT|ETIMEDOUT|TimeoutError|GOAWAY/i

/** 合并式刷新最多保留多少个地址，防止长期运行后无限增长。 */
const MAX_POOL = 8
/** 单个解析器的超时。启动瞬间机器很忙，2.5s 实测不够用。 */
const DEFAULT_RESOLVE_TIMEOUT_MS = 4000

/**
 * 把错误码归入四类，决定要不要拉黑：
 *   deterministic —— 该 IP 自身故障，一次即封
 *   transient     —— 累计到阈值才封
 *   never         —— 与 IP 无关，永不封
 *   unknown       —— 不认识，不封（宁可漏封也不误封）
 * @param {string} code
 * @returns {'deterministic'|'transient'|'never'|'unknown'}
 */
export function classifyFailure (code) {
  const text = String(code ?? '')
  if (text === '') return 'unknown'
  if (NEVER_BLOCK.test(text)) return 'never'
  if (DETERMINISTIC.test(text)) return 'deterministic'
  if (TRANSIENT.test(text)) return 'transient'
  return 'unknown'
}


/**
 * GeoDNS 按「递归解析器位置」分流，不同解析器的答案集并不相同。
 * 实测：system/AliDNS/DNSPod 给 2 台，114DNS 给另外 2 台。
 * 只问一个解析器，候选池就永远只有那台坏节点所在一组。
 * 顺序即优先级：第一个解析器的答案排在最前，其余并集追加在后。
 */
export const DEFAULT_RESOLVERS = [
  null,               // null = 系统解析器，保持就近优先
  '114.114.114.114',  // 实测能拿到另一组国内节点
  '223.5.5.5',
  '119.29.29.29',
]

/**
 * 并发问多个解析器并取并集。单个解析器失败/超时不影响其余。
 * @param {(string|null)[]} servers
 * @param {number} timeoutMs
 */
export function createResolverPool (servers = DEFAULT_RESOLVERS, timeoutMs = DEFAULT_RESOLVE_TIMEOUT_MS) {
  return async function resolve (host) {
    const tasks = servers.map(async (server) => {
      const resolver = new Resolver()
      if (server) resolver.setServers([server])
      const query = resolver.resolve4(host)
      const timeout = new Promise((_, reject) => {
        const timer = setTimeout(() => reject(Object.assign(new Error('resolver timeout'), { code: 'ETIMEOUT' })), timeoutMs)
        timer.unref?.()
      })
      return Promise.race([query, timeout])
    })
    const settled = await Promise.allSettled(tasks)
    const union = []
    const seen = new Set()
    for (const result of settled) {
      if (result.status !== 'fulfilled' || !Array.isArray(result.value)) continue
      for (const ip of result.value) {
        if (typeof ip === 'string' && ip !== '' && !seen.has(ip)) {
          seen.add(ip)
          union.push(ip)
        }
      }
    }
    return union
  }
}

/**
 * @param {{
 *   hosts: string[],
 *   blockMs?: number,
 *   maxBlockMs?: number,
 *   transientThreshold?: number,
 *   decayMs?: number,
 *   shouldBlock?: (input: { code?: string, transient: number }) => boolean,
 *   resolve?: (host: string) => Promise<string[]>,
 *   resolvers?: (string|null)[],
 *   resolveTimeoutMs?: number,
 *   log?: (message: string, fields?: object) => void,
 *   clock?: () => number,
 * }} options
 */
export function createEdgeSelector (options = {}) {
  const hosts = new Set((options.hosts ?? []).map((host) => String(host).toLowerCase()))
  const blockMs = Number.isFinite(options.blockMs) ? options.blockMs : DEFAULT_BLOCK_MS
  const maxBlockMs = Number.isFinite(options.maxBlockMs) ? options.maxBlockMs : DEFAULT_MAX_BLOCK_MS
  const transientThreshold = Number.isFinite(options.transientThreshold)
    ? options.transientThreshold
    : DEFAULT_TRANSIENT_THRESHOLD
  const decayMs = Number.isFinite(options.decayMs) ? options.decayMs : DEFAULT_DECAY_MS
  const shouldBlock = typeof options.shouldBlock === 'function'
    ? options.shouldBlock
    : ({ code, transient }) => {
        const kind = classifyFailure(code)
        if (kind === 'deterministic') return true
        if (kind === 'transient') return transient >= transientThreshold
        return false // never / unknown：宁可漏封，也不误封
      }
  const resolve = typeof options.resolve === 'function'
    ? options.resolve
    : options.resolvers === undefined
      ? (host) => new Resolver().resolve4(host)
      : createResolverPool(options.resolvers, options.resolveTimeoutMs)
  const log = typeof options.log === 'function' ? options.log : () => {}
  const clock = typeof options.clock === 'function' ? options.clock : Date.now

  /** host -> 当前解析到的 IP 列表（顺序即优先级） */
  const pools = new Map()
  /** `${host}|${ip}` -> { blockedUntil, blocks, transient, code, lastBlockAt } */
  const blocks = new Map()
  /** host -> 进行中的刷新 */
  const refreshing = new Map()

  let installed = false
  let fallbackLookup

  const keyOf = (host, ip) => `${host}|${ip}`

  function isBlocked (host, ip) {
    const state = blocks.get(keyOf(host, ip))
    if (state === undefined) return false
    if (state.blockedUntil > clock()) return true
    if (state.blockedUntil !== 0) {
      // 解封：清零瞬时计数，保留退避级别；久未复发则连退避级别一起归零
      state.blockedUntil = 0
      state.transient = 0
      if (clock() - (state.lastBlockAt ?? 0) > decayMs) state.blocks = 0
    }
    return false
  }

  /**
   * Re-resolve and MERGE into the pool. Concurrent calls share one promise.
   *
   * Merging rather than replacing matters at startup: the four resolver queries
   * race the rest of the Harness boot, and the first refresh often returns only
   * whichever resolver answered inside the timeout. Replacing would then freeze
   * that partial answer for the life of the process — measured once as a pool of
   * two 114DNS addresses with the system resolver's answers entirely missing.
   * Fresh answers keep their order (priority); older ones stay available, and a
   * bad one is handled by the blacklist rather than by disappearing silently.
   */
  function refresh (host) {
    if (refreshing.has(host)) return refreshing.get(host)
    const task = Promise.resolve()
      .then(() => resolve(host))
      .then((ips) => {
        if (!Array.isArray(ips) || ips.length === 0) return
        const fresh = [...new Set(ips.filter((ip) => typeof ip === 'string' && ip !== ''))]
        if (fresh.length === 0) return
        const previous = pools.get(host) ?? []
        const merged = [...fresh]
        for (const ip of previous) if (!merged.includes(ip)) merged.push(ip)
        const next = merged.slice(0, MAX_POOL)
        pools.set(host, next)
        log('edge-ip: pool refreshed', { host, pool: next, fresh, previous })
      })
      .catch((error) => {
        log('edge-ip: refresh failed', { host, error: String(error?.message ?? error) })
      })
      .finally(() => { refreshing.delete(host) })
    refreshing.set(host, task)
    return task
  }

  function choose (host, family) {
    const pool = pools.get(host) ?? []
    if (pool.length === 0) return undefined
    const byFamily = family === 4 ? pool.filter((ip) => !ip.includes(':')) : pool
    const source = byFamily.length > 0 ? byFamily : pool
    const healthy = source.filter((ip) => !isBlocked(host, ip))
    if (healthy.length > 0) return healthy[0]
    // 全被封：挑最早解封的那台，避免整条链路不可用
    const until = (ip) => blocks.get(keyOf(host, ip))?.blockedUntil ?? 0
    return [...source].sort((a, b) => until(a) - until(b))[0]
  }

  function lookup (hostname, opts, callback) {
    if (typeof opts === 'function') { callback = opts; opts = {} }
    const host = String(hostname ?? '').toLowerCase()
    if (!hosts.has(host) || typeof callback !== 'function') {
      return fallbackLookup.call(dns, hostname, opts, callback)
    }
    const all = opts?.all === true
    const family = Number(opts?.family) || 0
    const ip = choose(host, family)
    if (ip === undefined) {
      // 还没有候选池（首次解析未完成）→ 交还原函数，绝不阻塞请求
      return fallbackLookup.call(dns, hostname, opts, callback)
    }
    const resolvedFamily = ip.includes(':') ? 6 : 4
    const value = all ? [{ address: ip, family: resolvedFamily }] : ip
    return process.nextTick(() => callback(null, value, all ? undefined : resolvedFamily))
  }

  return {
    /** 接管 dns.lookup（幂等）。 */
    install () {
      if (installed) return
      fallbackLookup = dns.lookup
      dns.lookup = lookup
      installed = true
      for (const host of hosts) refresh(host)
    },

    /** 还原 dns.lookup。 */
    uninstall () {
      if (!installed) return
      dns.lookup = fallbackLookup
      installed = false
    },

    /**
     * 上游发现传输层故障时调用。返回 true 表示本次确实触发了拉黑。
     *
     * 拉黑时长按重复次数指数退避：blockMs × 2^(blocks-1)，上限 maxBlockMs。
     * 已经在封禁中的 IP 再次失败只累计次数，不延长到期时间（避免重试风暴把它无限推后）。
     *
     * @param {{host?: string, ip?: string, code?: string}} failure
     */
    reportFailure ({ host, ip, code } = {}) {
      const target = String(host ?? '').toLowerCase()
      if (!hosts.has(target) || typeof ip !== 'string' || ip === '') return false

      const key = keyOf(target, ip)
      const state = blocks.get(key) ?? { blockedUntil: 0, blocks: 0, transient: 0, lastBlockAt: 0 }
      blocks.set(key, state)

      const now = clock()
      state.transient += 1
      if (state.blockedUntil > now) {
        log('edge-ip: already blocked', { host: target, ip, code, transient: state.transient })
        return false
      }

      if (!shouldBlock({ code, transient: state.transient })) {
        log('edge-ip: not blocking', {
          host: target, ip, code, kind: classifyFailure(code), transient: state.transient,
        })
        return false
      }

      state.blocks += 1
      state.transient = 0
      state.code = code
      state.lastBlockAt = now
      state.blockedUntil = now + Math.min(blockMs * 2 ** (state.blocks - 1), maxBlockMs)
      log('edge-ip: blocked', {
        host: target, ip, code, blocks: state.blocks, blockMs: state.blockedUntil - now,
      })
      // 关键：拉黑的同时重新解析，才可能拿到新的 IP
      refresh(target)
      return true
    },

    /** 当前候选池快照，面板/日志用。 */
    snapshot () {
      const out = {}
      for (const host of hosts) {
        const now = clock()
        out[host] = (pools.get(host) ?? []).map((ip) => {
          const state = blocks.get(keyOf(host, ip))
          const blocked = state !== undefined && state.blockedUntil > now
          return {
            ip,
            blocked,
            code: state?.code,
            blocks: state?.blocks ?? 0,
            transient: state?.transient ?? 0,
            releaseAt: blocked ? new Date(state.blockedUntil).toISOString() : undefined,
          }
        })
      }
      return out
    },

    /** 供测试用：强制刷新。 */
    refresh,
  }
}
