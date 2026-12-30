import { mkdir } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../../', import.meta.url))
const build = await Bun.build({
  /**
   * What each connection thread runs
   */
  entrypoints: [`${root}src/threads/script/index.ts`],
  /**
   * Runs on Bun as well
   */
  target: 'node',
  /**
   * Keeps the package small
   */
  minify: true,
})
const [script] = build.outputs
if (script === undefined) throw new Error('Script was not built')

await mkdir(`${root}src/threads/bundle`, { recursive: true })
await Bun.write(
  `${root}src/threads/bundle/index.ts`,
  `export const source: string = ${JSON.stringify(await script.text())}\n`,
)
