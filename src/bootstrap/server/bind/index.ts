import type { TcpBindOptions } from '../tcp/index.ts'
import type { UnixBindOptions } from '../unix/index.ts'

/**
 * Either a TCP or a Unix target
 */
export type BindOptions = TcpBindOptions | UnixBindOptions
