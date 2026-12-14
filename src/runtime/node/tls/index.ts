import { Buffer } from 'node:buffer'
import { readFileSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import type {
  ConnectionOptions,
  SecureContextOptions,
  SecureVersion,
  TlsOptions,
} from 'node:tls'

import type { RuntimeTlsOptions, RuntimeTlsSource } from '../../types/index.ts'

/**
 * Turns runtime TLS options into Node TLS settings
 * @class
 */
export class NodeTlsConverter {
  /**
   * Default milliseconds allowed for a server TLS handshake
   */
  public static readonly defaultHandshakeTimeoutMs: number = 10_000

  /**
   * Input TLS settings
   */
  private readonly tls: RuntimeTlsOptions

  /**
   * @param tls caller TLS settings
   */
  private constructor(tls: RuntimeTlsOptions) {
    this.tls = tls
  }

  /**
   * Wraps TLS settings for conversion
   * @param tls caller TLS settings
   */
  public static from(tls: RuntimeTlsOptions): NodeTlsConverter {
    return new NodeTlsConverter(tls)
  }

  /**
   * Server options for node:tls
   */
  public async toServerOptions(): Promise<TlsOptions> {
    const tls = this.tls
    const context = await this.toSecureContextAsync()
    const options: TlsOptions = {
      ...context,
      ...(tls.requestCert === undefined
        ? {}
        : { requestCert: tls.requestCert }),
      ...(tls.rejectUnauthorized === undefined
        ? {}
        : { rejectUnauthorized: tls.rejectUnauthorized }),
      ...(tls.alpnProtocols === undefined
        ? {}
        : {
            ALPNProtocols:
              tls.alpnProtocols instanceof Uint8Array
                ? tls.alpnProtocols
                : [...tls.alpnProtocols],
          }),
      /**
       * Maximum milliseconds allowed for the TLS handshake
       */
      handshakeTimeout:
        tls.handshakeTimeout ?? NodeTlsConverter.defaultHandshakeTimeoutMs,
    }
    return options
  }

  /**
   * Client options for node:tls
   */
  public async toClientOptions(): Promise<ConnectionOptions> {
    const tls = this.tls
    const context = await this.toSecureContextAsync()
    const options: ConnectionOptions = {
      ...context,
      ...(tls.rejectUnauthorized === undefined
        ? {}
        : { rejectUnauthorized: tls.rejectUnauthorized }),
      ...(tls.serverName === undefined ? {} : { servername: tls.serverName }),
      ...(tls.alpnProtocols === undefined
        ? {}
        : {
            ALPNProtocols:
              tls.alpnProtocols instanceof Uint8Array
                ? tls.alpnProtocols
                : [...tls.alpnProtocols],
          }),
      ...(tls.handshakeTimeout === undefined
        ? {}
        : { handshakeTimeout: tls.handshakeTimeout }),
    }
    return options
  }

  /**
   * Context options for in-place TLS reloads
   */
  public toSecureContextSync(): SecureContextOptions {
    const tls = this.tls
    const key = NodeTlsConverter.resolveSourceSync(tls.key)
    const cert = NodeTlsConverter.resolveSourceSync(tls.cert)
    const ca = NodeTlsConverter.resolveSourceSync(tls.ca)
    const dhparam =
      tls.dhParamsFile === undefined
        ? undefined
        : readFileSync(tls.dhParamsFile)

    return NodeTlsConverter.assembleContext(tls, key, cert, ca, dhparam)
  }

  /**
   * Context options including Blob sources
   */
  private async toSecureContextAsync(): Promise<SecureContextOptions> {
    const tls = this.tls
    const [key, cert, ca, dhparam] = await Promise.all([
      NodeTlsConverter.resolveSourceAsync(tls.key),
      NodeTlsConverter.resolveSourceAsync(tls.cert),
      NodeTlsConverter.resolveSourceAsync(tls.ca),
      tls.dhParamsFile === undefined
        ? Promise.resolve<Buffer | undefined>(undefined)
        : readFile(tls.dhParamsFile),
    ])

    return NodeTlsConverter.assembleContext(tls, key, cert, ca, dhparam)
  }

  /**
   * Combines resolved key, cert and ca fields with scalar TLS settings
   * @param tls caller TLS configuration
   * @param key resolved private key material
   * @param cert resolved certificate chain
   * @param ca resolved trusted authorities
   * @param dhparam resolved Diffie-Hellman parameters
   */
  private static assembleContext(
    tls: RuntimeTlsOptions,
    key: string | Buffer | (string | Buffer)[] | undefined,
    cert: string | Buffer | (string | Buffer)[] | undefined,
    ca: string | Buffer | (string | Buffer)[] | undefined,
    dhparam: Buffer | undefined,
  ): SecureContextOptions {
    const options: SecureContextOptions = {
      ...(key === undefined ? {} : { key }),
      ...(cert === undefined ? {} : { cert }),
      ...(ca === undefined ? {} : { ca }),
      ...(tls.passphrase === undefined ? {} : { passphrase: tls.passphrase }),
      ...(tls.ciphers === undefined ? {} : { ciphers: tls.ciphers }),
      ...(tls.minVersion === undefined
        ? {}
        : { minVersion: tls.minVersion as SecureVersion }),
      ...(tls.maxVersion === undefined
        ? {}
        : { maxVersion: tls.maxVersion as SecureVersion }),
      ...(dhparam === undefined ? {} : { dhparam }),
    }
    return options
  }

  /**
   * Resolves a TLS source asynchronously
   * @param source certificate or key source
   */
  private static async resolveSourceAsync(
    source: RuntimeTlsSource | undefined,
  ): Promise<string | Buffer | (string | Buffer)[] | undefined> {
    if (source === undefined) return undefined
    if (Array.isArray(source)) {
      const items = await Promise.all(
        source.map(
          (
            entry: string | Uint8Array | ArrayBuffer | Blob,
          ): Promise<string | Buffer> =>
            NodeTlsConverter.resolveEntryAsync(entry),
        ),
      )
      return items
    }

    return NodeTlsConverter.resolveEntryAsync(
      source as string | Uint8Array | ArrayBuffer | Blob,
    )
  }

  /**
   * Resolves one TLS source item asynchronously
   * @param entry single certificate or key source
   */
  private static async resolveEntryAsync(
    entry: string | Uint8Array | ArrayBuffer | Blob,
  ): Promise<string | Buffer> {
    if (typeof entry === 'string') return entry
    if (entry instanceof Uint8Array) {
      return Buffer.from(entry.buffer, entry.byteOffset, entry.byteLength)
    }

    if (entry instanceof ArrayBuffer) return Buffer.from(entry)

    return Buffer.from(await entry.arrayBuffer())
  }

  /**
   * Resolves a TLS source synchronously for in-place certificate reload
   * @param source certificate or key source
   */
  private static resolveSourceSync(
    source: RuntimeTlsSource | undefined,
  ): string | Buffer | (string | Buffer)[] | undefined {
    if (source === undefined) return undefined
    if (Array.isArray(source)) {
      return source.map(
        (entry: string | Uint8Array | ArrayBuffer | Blob): string | Buffer =>
          NodeTlsConverter.resolveEntrySync(entry),
      )
    }

    return NodeTlsConverter.resolveEntrySync(
      source as string | Uint8Array | ArrayBuffer | Blob,
    )
  }

  /**
   * Resolves one in-memory TLS entry synchronously
   * @param entry single certificate or key source
   */
  private static resolveEntrySync(
    entry: string | Uint8Array | ArrayBuffer | Blob,
  ): string | Buffer {
    if (typeof entry === 'string') return entry
    if (entry instanceof Uint8Array) {
      return Buffer.from(entry.buffer, entry.byteOffset, entry.byteLength)
    }

    if (entry instanceof ArrayBuffer) return Buffer.from(entry)

    throw new Error('Blob TLS sources cannot be reloaded synchronously')
  }
}
