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
    const port = 22000 + Math.floor(Math.random() * 1000)
    const cluster = new Cluster({
      script: `${import.meta.dir}/../fixtures/worker/index.ts`,
      workers: 2,
      env: { PORT: String(port) },
    }).start()
    clusters.push(cluster)
    const seen = new Set<string>()

    for (let attempt = 0; attempt < 200 && seen.size < 2; attempt++) {
      const line = await greet(port)
      if (line === '') await Bun.sleep(20)
      else seen.add(line)
    }

    expect<string[]>([...seen].sort()).toEqual(['worker 0', 'worker 1'])
    expect<number>(cluster.size).toBe(2)
  }, 15000)

  test('backs off a crashing worker and fails a broken stop', async (): Promise<void> => {
    const starts = join(tmpdir(), `netify-starts-${crypto.randomUUID()}`)
    const stopping = Bun.spawn({
      cmd: ['bun', `${import.meta.dir}/../fixtures/stop/index.ts`],
      stdout: 'pipe',
      stderr: 'pipe',
    })
    const cluster = new Cluster({
      script: `${import.meta.dir}/../fixtures/crash/index.ts`,
      workers: 1,
      env: { STARTS: starts },
    }).start()
    clusters.push(cluster)

    await Bun.sleep(1500)
    const restarts = cluster.stats.restarts
    await cluster.stop()
    const count = existsSync(starts)
      ? readFileSync(starts, 'utf8').trim().split('\n').length
      : 0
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
      script: `${import.meta.dir}/../fixtures/reload/index.ts`,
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
})
