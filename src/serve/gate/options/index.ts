import type { Logger } from '../../../logger/index.ts'
import type { UpgradeHandler } from '../handler/index.ts'

/**
 * Rules for each request
 */
export type UpgradeGateOptions = {
  /**
   * Path that upgrades, or null
   */
  readonly path: string | null

  /**
   * Open connections allowed at once
   */
  readonly maxConnections: number

  /**
   * Open connections allowed from one IP
   */
  readonly maxConnectionsPerAddress: number

  /**
   * Upgrade hook, or null
   */
  readonly upgrade: UpgradeHandler | null

  /**
   * Hears about upgrades that broke
   */
  readonly logger: Logger
}
