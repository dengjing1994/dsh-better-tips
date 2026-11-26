/**
 * Size-capped JSONL journal for `dsh-better-tips`.
 *
 * The in-memory evidence ring disappears when the Host restarts, which is
 * exactly when a transport failure is usually investigated. This module keeps
 * the same evidence on disk: append-only JSONL, rotated by file size and pruned
 * by total size (no time-based retention, as requested).
 *
 * Rules:
 * - Failures only. The caller decides what is a failure.
 * - Never throws into the request path: every error goes to `onError`.
 * - Writes are serialized through one promise chain, so lines never interleave.
 * - A header line (runtime/environment) is written once per file.
 * @module dsh-better-tips/journal
 */

import { appendFile, mkdir, readdir, readFile, stat, unlink } from 'node:fs/promises'
import { join } from 'node:path'

const DEFAULT_MAX_FILE_BYTES = 5 * 1024 * 1024
const DEFAULT_MAX_TOTAL_BYTES = 50 * 1024 * 1024

/** `YYYYMMDD-HHMMSS` in local time, for a sortable file name. */
function stamp (date) {
  const pad = (value) => String(value).padStart(2, '0')
  return [
    date.getFullYear(),
    pad(date.getMonth() + 1),
    pad(date.getDate()),
    '-',
    pad(date.getHours()),
    pad(date.getMinutes()),
    pad(date.getSeconds()),
  ].join('')
}

function positiveInteger (value, fallback) {
  return Number.isSafeInteger(value) && value > 0 ? value : fallback
}

/**
 * @param {{
 *   dir: string,
 *   maxFileBytes?: number,
 *   maxTotalBytes?: number,
 *   header?: () => object,
 *   onError?: (error: unknown) => void,
 *   clock?: () => Date,
 * }} options
 */
export function createJournal (options) {
  const dir = String(options?.dir ?? '')
  const maxFileBytes = positiveInteger(options?.maxFileBytes, DEFAULT_MAX_FILE_BYTES)
  const maxTotalBytes = positiveInteger(options?.maxTotalBytes, DEFAULT_MAX_TOTAL_BYTES)
  const header = typeof options?.header === 'function' ? options.header : undefined
  const onError = typeof options?.onError === 'function' ? options.onError : undefined
  const clock = typeof options?.clock === 'function' ? options.clock : () => new Date()

  let queue = Promise.resolve()
  let current
  let counter = 0
  let closed = false

  const report = (error) => {
    try {
      onError?.(error)
    } catch {
      // An error reporter must never become an error source.
    }
  }

  async function listFiles () {
    let names
    try {
      names = await readdir(dir)
    } catch {
      return []
    }
    const entries = []
    for (const name of names) {
      if (!name.endsWith('.jsonl')) continue
      const path = join(dir, name)
      try {
        const info = await stat(path)
        entries.push({ path, size: info.size, mtimeMs: info.mtimeMs })
      } catch {
        // A file that vanished between readdir and stat is simply absent.
      }
    }
    return entries.sort((left, right) => left.mtimeMs - right.mtimeMs)
  }

  async function prune () {
    const entries = await listFiles()
    let total = entries.reduce((sum, entry) => sum + entry.size, 0)
    for (const entry of entries) {
      if (total <= maxTotalBytes) break
      if (current !== undefined && entry.path === current.path) continue
      try {
        await unlink(entry.path)
        total -= entry.size
      } catch {
        // Another writer may have removed it first.
      }
    }
  }

  async function open () {
    await mkdir(dir, { recursive: true })
    const base = `failures-${stamp(clock())}-${process.pid}`
    let path
    for (;;) {
      counter += 1
      path = join(dir, `${base}-${counter}.jsonl`)
      try {
        await stat(path)
      } catch {
        break
      }
    }
    current = { path, bytes: 0 }
    if (header !== undefined) {
      const line = `${JSON.stringify(header())}\n`
      await appendFile(path, line, 'utf8')
      current.bytes += Buffer.byteLength(line)
    }
    await prune()
  }

  function write (line) {
    const bytes = Buffer.byteLength(line)
    queue = queue.then(async () => {
      if (closed) return
      try {
        if (current === undefined) await open()
        if (current.bytes > 0 && current.bytes + bytes > maxFileBytes) await open()
        await appendFile(current.path, line, 'utf8')
        current.bytes += bytes
        if (current.bytes > maxFileBytes) await prune()
      } catch (error) {
        report(error)
      }
    })
    return queue
  }

  return {
    /** Append one JSON-serializable record. Resolves after the line is written. */
    append (record) {
      return write(`${JSON.stringify(record)}\n`)
    },
    /** Wait for every queued line. */
    flush () {
      return queue
    },
    /**
     * Newest failure lines across the retained files, oldest first. Used at
     * Host startup to rebuild the evidence index after a restart.
     * @param {number} [limit]
     */
    async recentFailures (limit = 500) {
      await queue
      const entries = await listFiles()
      const records = []
      for (const entry of entries.slice(-5)) {
        let text = ''
        try {
          text = await readFile(entry.path, 'utf8')
        } catch {
          continue
        }
        for (const line of text.split('\n')) {
          if (line === '') continue
          try {
            const record = JSON.parse(line)
            if (record?.kind === 'failure') records.push(record)
          } catch {
            // A torn last line is not a reason to drop the rest.
          }
        }
      }
      return records.slice(-Math.max(1, limit))
    },
    /** Stop accepting writes after the current queue drains. */
    async close () {
      await queue
      closed = true
    },
    /** Current file path, once the first line has opened one. */
    get path () {
      return current?.path
    },
  }
}
