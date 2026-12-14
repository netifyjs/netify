import type { TcpConnectOptions } from '../tcp/index.ts'
import type { UnixConnectOptions } from '../unix/index.ts'

/**
 * Either a TCP or a Unix target
 */
export type ConnectOptions = TcpConnectOptions | UnixConnectOptions
