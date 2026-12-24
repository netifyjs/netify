import { describe, expect, test } from 'bun:test'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { Runtime } from '../../../src/runtime/index.ts'

describe.skipIf(!Runtime.isBun)('ThreadSource', (): void => {
  test('starts threads from a server bundled into one file', async (): Promise<void> => {
    const folder = await mkdtemp(join(tmpdir(), 'netify-'))
    const source = new URL('../../../src/tcp/index.ts', import.meta.url)
      .pathname
    try {
      await Bun.write(
        join(folder, 'server.ts'),
        `import { ServerBootstrap } from '${source}'
        const server = await new ServerBootstrap().options({ threads: 2 }).childHandler(() => {}).bind({ port: 0 })
        await server.close()
        console.log('closed')`,
      )
      const built = await Bun.build({
        entrypoints: [join(folder, 'server.ts')],
        target: 'bun',
        outdir: join(folder, 'out'),
      })
      const run = Bun.spawnSync(['bun', join(folder, 'out/server.js')], {
        cwd: folder,
      })

      expect<number>(built.outputs.length).toBe(1)
      expect<string>(run.stderr.toString()).toBe('')
      expect<string>(run.stdout.toString()).toBe('closed\n')
    } finally {
      await rm(folder, { recursive: true })
    }
  })
})
