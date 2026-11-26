import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readdir, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createJournal } from '../lib/journal.js'

async function tempDir () {
  return mkdtemp(join(tmpdir(), 'better-tips-journal-'))
}

async function journalFiles (dir) {
  return (await readdir(dir)).filter((name) => name.endsWith('.jsonl')).sort()
}

test('journal writes one header line and then the records', async () => {
  const dir = await tempDir()
  const journal = createJournal({ dir, header: () => ({ kind: 'env', pid: 42 }) })
  await journal.append({ kind: 'failure', code: 'TRANSPORT' })
  await journal.append({ kind: 'failure', code: 'TIMEOUT' })
  await journal.close()

  const files = await journalFiles(dir)
  assert.equal(files.length, 1)
  const lines = (await readFile(join(dir, files[0]), 'utf8')).trim().split('\n').map((line) => JSON.parse(line))
  assert.deepEqual(lines[0], { kind: 'env', pid: 42 })
  assert.deepEqual(lines.slice(1).map((line) => line.code), ['TRANSPORT', 'TIMEOUT'])
})

test('journal rotates by file size and keeps every record', async () => {
  const dir = await tempDir()
  const journal = createJournal({ dir, maxFileBytes: 120, maxTotalBytes: 1024 * 1024 })
  const total = 9
  for (let index = 0; index < total; index += 1) {
    await journal.append({ index, padding: 'x'.repeat(40) })
  }
  await journal.close()

  const files = await journalFiles(dir)
  assert.ok(files.length > 1, 'expected more than one rotated file')
  const records = []
  for (const file of files) {
    const lines = (await readFile(join(dir, file), 'utf8')).trim().split('\n').map((line) => JSON.parse(line))
    records.push(...lines)
  }
  assert.deepEqual(records.map((record) => record.index).sort((a, b) => a - b), Array.from({ length: total }, (_, index) => index))
})

test('journal prunes the oldest files when the total budget is exceeded', async () => {
  const dir = await tempDir()
  const journal = createJournal({ dir, maxFileBytes: 100, maxTotalBytes: 260 })
  for (let index = 0; index < 20; index += 1) {
    await journal.append({ index, padding: 'x'.repeat(40) })
  }
  await journal.close()

  const files = await journalFiles(dir)
  assert.ok(files.length <= 5, `expected pruning, got ${files.length} files`)
  const newest = files.at(-1)
  const lines = (await readFile(join(dir, newest), 'utf8')).trim().split('\n').map((line) => JSON.parse(line))
  assert.ok(lines.some((line) => line.index === 19), 'the newest record must survive')
})

test('journal never throws when its directory is unusable', async () => {
  const dir = await tempDir()
  const notADirectory = join(dir, 'blocked')
  await writeFile(notADirectory, 'file, not a directory')
  const journal = createJournal({ dir: notADirectory })
  await journal.append({ kind: 'failure', code: 'TRANSPORT' })
  await journal.close()
  assert.equal(journal.path, undefined)
})
