import { expect, test } from 'bun:test'
import { readdir } from 'node:fs/promises'
import { join } from 'node:path'

test('serves the same classes from each entry point as from the main one', async (): Promise<void> => {
  const folder = join(import.meta.dirname, '../../src/entry')
  const found = await readdir(folder)
  const names = found.filter((name: string): boolean => !name.includes('.'))
  const main = (await import('../../src/index.ts')) as Record<string, unknown>
  const served = new Set<string>()

  for (const name of names) {
    const entry = (await import(join(folder, name, 'index.ts'))) as Record<
      string,
      unknown
    >

    for (const [key, value] of Object.entries(entry)) {
      expect<unknown>(value).toBe(main[key])
      served.add(key)
    }
  }

  expect<string[]>([...served].sort()).toEqual(Object.keys(main).sort())
})
