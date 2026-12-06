import { describe, expect, test } from 'bun:test'

import { RestartPolicy } from '../../../src/cluster/index.ts'

describe('RestartPolicy', (): void => {
  test('restarts at once, backs off on quick crashes and starts over after a stable run', async (): Promise<void> => {
    const policy = new RestartPolicy(1, false)
    let spawned = 0
    const spawn = (): void => {
      spawned += 1
    }

    policy.restart(0, false, spawn)
    policy.restart(0, false, spawn)
    const backedOff = spawned
    await Bun.sleep(300)
    const afterWait = spawned
    policy.restart(0, true, spawn)
    policy.restart(0, false, spawn)
    policy.restart(0, false, spawn)
    policy.cancel()
    await Bun.sleep(300)

    expect<number[]>([backedOff, afterWait, spawned]).toEqual([1, 2, 4])
  })
})
