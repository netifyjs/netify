import { afterEach, describe, expect, test } from 'bun:test'
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { Cluster } from '../../src/cluster/index.ts'
import { caught } from '../fixtures/rejection/index.ts'
import { TestPorts } from '../fixtures/ports/index.ts'

const clusters: Cluster[] = []

/**
 * Reads the greeting, or empty
 * @param port cluster port
 */
const greet = async (port: number): Promise<string> => {
  const line = Promise.withResolvers<string>()

  await Bun.connect({
    hostname: '127.0.0.1',
    port,
    socket: {
      /**
       * First line back is the greeting
       */
      data: (socket, bytes: Uint8Array): void => {
        line.resolve(new TextDecoder().decode(bytes).trim())
        socket.end()
      },
    },
  }).catch((): void => {
    line.resolve('')
  })
  return line.promise
}

afterEach(async (): Promise<void> => {
  await Promise.all(
    clusters.splice(0).map((cluster: Cluster): Promise<void> => cluster.stop()),
  )
})

describe('Cluster', (): void => {
  test('shares one port between workers', async (): Promise<void> => {
    const port = await new TestPorts().take()
    const cluster = new Cluster({
      script: `${import.meta.dirname}/../fixtures/worker/index.ts`,
      workers: 2,
      env: { PORT: String(port) },
    }).start()
    clusters.push(cluster)
    const seen = new Set<string>()
    const deadline = Date.now() + 10000

    while (seen.size < 2 && Date.now() < deadline) {
      const line = await greet(port)
      if (line === '') await Bun.sleep(20)
      else seen.add(line)
    }

    expect<string[]>([...seen].sort()).toEqual(['worker 0', 'worker 1'])
    expect<number>(cluster.size).toBe(2)
  }, 15000)

  test('keeps a worker going through Ctrl+C and stops it once the parent goes', async (): Promise<void> => {
    const worker = Bun.spawn({
      cmd: ['bun', `${import.meta.dirname}/../fixtures/interrupt/index.ts`],
      stdout: 'pipe',
      stderr: 'pipe',
      /**
       * Gives the worker a parent to lose
       */
      ipc: (): void => undefined,
    })
    const output = worker.stdout.getReader()
    await output.read()

    worker.kill('SIGINT')
    await Bun.sleep(200)
    const survived = worker.exitCode === null
    worker.disconnect()
    let printed = ''
    for (;;) {
      const chunk = await output.read()
      if (chunk.done) break

      printed += new TextDecoder().decode(chunk.value)
    }

    const code = await worker.exited

    expect<boolean>(survived).toBe(true)
    expect<number>(code).toBe(0)
    expect<string>(printed).toContain('stopped')
  }, 10000)

  test('backs off a crashing worker and fails a broken stop', async (): Promise<void> => {
    const starts = join(tmpdir(), `netify-starts-${crypto.randomUUID()}`)
    const stopping = Bun.spawn({
      cmd: ['bun', `${import.meta.dirname}/../fixtures/stop/index.ts`],
      stdout: 'pipe',
      stderr: 'pipe',
    })
    const cluster = new Cluster({
      script: `${import.meta.dirname}/../fixtures/crash/index.ts`,
      workers: 1,
      env: { STARTS: starts },
    }).start()
    clusters.push(cluster)

    const started = (): number =>
      existsSync(starts)
        ? readFileSync(starts, 'utf8').trim().split('\n').length
        : 0
    const deadline = Date.now() + 6000

    await Bun.sleep(1500)
    while (started() < 2 && Date.now() < deadline) await Bun.sleep(20)

    await cluster.stop()
    const restarts = cluster.stats.restarts
    const count = started()
    rmSync(starts, { force: true })
    await stopping.stdout.getReader().read()
    stopping.kill('SIGTERM')
    const code = await stopping.exited
    const logged = await new Response(stopping.stderr).text()

    expect<number>(count).toBeGreaterThanOrEqual(2)
    expect<number>(count).toBeLessThanOrEqual(5)
    expect<number>(restarts).toBeGreaterThanOrEqual(count - 1)
    expect<number>(code).toBe(1)
    expect<string>(logged).toContain('Stop callback failed')
  }, 10000)

  test('keeps the old worker if its replacement never gets ready', async (): Promise<void> => {
    const folder = mkdtempSync(join(tmpdir(), 'netify-reload-'))
    const cluster = new Cluster({
      script: `${import.meta.dirname}/../fixtures/reload/index.ts`,
      workers: 1,
      env: { FOLDER: folder },
    }).start()
    clusters.push(cluster)
    await cluster.whenReady()
    const old = Number(readFileSync(join(folder, 'pid'), 'utf8'))

    writeFileSync(join(folder, 'broken'), '')
    const error = await caught(cluster.reload())
    const survived = process.kill(old, 0)
    rmSync(join(folder, 'broken'))
    await cluster.reload()
    const fresh = Number(readFileSync(join(folder, 'pid'), 'utf8'))
    const interrupted = caught(cluster.reload())
    const twice = await caught(cluster.reload())
    await cluster.stop()
    const stopped = await interrupted
    const last = Number(readFileSync(join(folder, 'pid'), 'utf8'))
    rmSync(folder, { recursive: true })

    expect<string>(error.message).toBe('Worker is not ready')
    expect<boolean>(survived).toBe(true)
    expect<number>(fresh).not.toBe(old)
    expect<string>(twice.message).toBe('Cluster is reloading')
    expect<string>(stopped.message).toBe('Cluster is not running')
    expect<() => boolean>(() => process.kill(fresh, 0)).toThrow()
    expect<() => boolean>(() => process.kill(last, 0)).toThrow()
  }, 15000)

  test('waits for the worker that replaces a crashed one and gives up on one that never starts', async (): Promise<void> => {
    const folder = mkdtempSync(join(tmpdir(), 'netify-tardy-'))
    const open = (crashes: number, readyTimeout: number): Cluster => {
      const cluster = new Cluster({
        script: `${import.meta.dirname}/../fixtures/tardy/index.ts`,
        workers: 1,
        readyTimeout,
        env: {
          STARTS: join(folder, String(crashes)),
          CRASHES: String(crashes),
        },
      }).start()
      clusters.push(cluster)
      return cluster
    }

    const recovering = open(1, 5000)
    await recovering.whenReady()
    const { restarts, alive } = recovering.stats
    const error = await caught(open(1000, 400).whenReady())
    const stopping = open(1001, 5000)
    const waiting = caught(stopping.whenReady())
    await stopping.stop()
    const stopped = await waiting
    rmSync(folder, { recursive: true })

    expect<number[]>([restarts, alive]).toEqual([1, 1])
    expect<string>(error.message).toBe('Worker is not ready')
    expect<string>(stopped.message).toBe('Cluster is not running')
  }, 15000)
})
