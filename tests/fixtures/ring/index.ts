import { parentPort } from 'node:worker_threads'

import { SharedRingBuffer } from '../../../src/worker/ring/index.ts'

/**
 * Job message sent to the ring consumer worker
 */
type RingJob = {
  /**
   * Shared ring memory created by the producer
   */
  readonly buffer: SharedArrayBuffer

  /**
   * Number of frames expected before finishing
   */
  readonly count: number
}

/**
 * Result posted back after reading every expected frame
 */
type RingReport = {
  /**
   * Frames read and verified
   */
  readonly received: number

  /**
   * Whether every frame matched its sequence and byte pattern
   */
  readonly valid: boolean
}

parentPort?.once('message', ({ buffer, count }: RingJob): void => {
  const ring = SharedRingBuffer.from(buffer)
  const scratch = new Uint8Array(512)
  let received = 0
  let valid = true

  while (received < count) {
    const length = ring.readInto(scratch)
    if (length === -1) {
      ring.wait(20)
      continue
    }

    const expectedLength = received % 10 === 0 ? 0 : 4 + ((received * 7) % 120)
    if (length !== expectedLength) {
      valid = false
      break
    }

    if (length >= 4) {
      const sequence =
        ((scratch[0] ?? 0) << 24) |
        ((scratch[1] ?? 0) << 16) |
        ((scratch[2] ?? 0) << 8) |
        (scratch[3] ?? 0)
      if (sequence !== received) {
        valid = false
        break
      }

      const tag = received & 0xff
      for (let index = 4; index < length; index++) {
        if (scratch[index] !== ((tag + index) & 0xff)) {
          valid = false
          break
        }
      }

      if (!valid) break
    }

    received += 1
  }

  const report: RingReport = { received, valid }
  parentPort?.postMessage(report)
})
