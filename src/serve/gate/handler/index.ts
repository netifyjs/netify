import type { UpgradeVerdict } from '../verdict/index.ts'

/**
 * Vets a request before the upgrade
 */
export type UpgradeHandler = (
  request: Request,
) => UpgradeVerdict | Promise<UpgradeVerdict>
