import type { StepKind } from '../kind/index.ts'

/**
 * One thing waiting its turn to go down the pipeline
 */
export type OffloadStep = {
  /**
   * What it hands on
   */
  kind: StepKind

  /**
   * The message or error, once known
   */
  value: unknown

  /**
   * Whether it can go now
   */
  ready: boolean

  /**
   * Whether it came from the pool
   */
  readonly job: boolean

  /**
   * Whether value is a pooled ByteBuf retained by this handler
   */
  readonly retained: boolean
}
