import { type ClientOptions, WebSocket } from 'ws'

/**
 * Bun's extra client options
 */
type TestWebSocketOptions = {
  /**
   * Who to trust
   */
  readonly tls?: {
    /**
     * PEM certificate authority
     */
    readonly ca: string

    /**
     * Name on the certificate
     */
    readonly serverName: string
  }
}

/**
 * WebSocket client with Bun's options and pings
 * @class
 */
export class TestWebSocket extends WebSocket {
  /**
   * @param url where to connect
   * @param options protocols or Bun's options
   */
  public constructor(
    url: string,
    options: string | string[] | TestWebSocketOptions = [],
  ) {
    const plain = typeof options === 'string' || Array.isArray(options)
    const trust: ClientOptions & { servername?: string } = {}
    if (!plain && options.tls !== undefined) {
      trust.ca = options.tls.ca
      trust.servername = options.tls.serverName
    }

    super(url, plain ? options : [], trust)
  }
}
