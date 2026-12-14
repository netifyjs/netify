import type { RuntimeTlsSource } from '../source/index.ts'

/**
 * Structural TLS configuration accepted by both Bun and Node
 */
export type RuntimeTlsOptions = {
  /**
   * Private key material
   */
  readonly key?: RuntimeTlsSource | undefined

  /**
   * Public certificate chain
   */
  readonly cert?: RuntimeTlsSource | undefined

  /**
   * Trusted certificate authorities
   */
  readonly ca?: RuntimeTlsSource | undefined

  /**
   * Passphrase protecting an encrypted key
   */
  readonly passphrase?: string | undefined

  /**
   * Whether peer certificates are checked
   */
  readonly rejectUnauthorized?: boolean | undefined

  /**
   * Whether the server asks clients for a certificate
   */
  readonly requestCert?: boolean | undefined

  /**
   * Expected TLS server name for SNI and verification
   */
  readonly serverName?: string | undefined

  /**
   * Allowed cipher suite list
   */
  readonly ciphers?: string | undefined

  /**
   * Minimum TLS protocol version
   */
  readonly minVersion?: string | undefined

  /**
   * Maximum TLS protocol version
   */
  readonly maxVersion?: string | undefined

  /**
   * Path to Diffie-Hellman parameters
   */
  readonly dhParamsFile?: string | undefined

  /**
   * Advertised ALPN protocol names
   */
  readonly alpnProtocols?: readonly string[] | Uint8Array | undefined

  /**
   * Milliseconds allowed for a TLS handshake
   */
  readonly handshakeTimeout?: number | undefined

  /**
   * Extra runtime-specific TLS settings
   */
  readonly [key: string]: unknown
}
