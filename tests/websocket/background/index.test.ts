import { expect, test } from 'bun:test'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { fileURLToPath } from 'node:url'

test('lets the process exit with a socket still open', async (): Promise<void> => {
  const child = spawn(
    process.execPath,
    [
      fileURLToPath(
        new URL('../../fixtures/background/index.ts', import.meta.url),
      ),
    ],
    { stdio: ['ignore', 'pipe', 'inherit'] },
  )
  const [port] = (await once(child.stdout, 'data')) as [Buffer]
  const socket = new WebSocket(`ws://127.0.0.1:${port.toString().trim()}`)
  await once(socket, 'open')

  const start = performance.now()
  child.kill('SIGTERM')
  const [code] = (await once(child, 'exit')) as [number]
  expect(code).toBe(0)
  expect(performance.now() - start).toBeLessThan(2000)
})
