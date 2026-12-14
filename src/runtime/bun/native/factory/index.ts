import type { NativeBunWorker } from '../worker/index.ts'

/**
 * Constructor for a native Bun Web Worker
 */
export type NativeBunWorkerConstructor = new (
  script: string | URL,
  options?: Readonly<Record<string, unknown>>,
) => NativeBunWorker
