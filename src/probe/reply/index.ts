import { HttpResponseStatus } from '../../codec/http/status/index.ts'

/**
 * Rendered HTTP response payload produced by the probe router
 * @class
 */
export class ProbeReply {
  /**
   * HTTP 405 status instance
   */
  private static readonly methodNotAllowed: HttpResponseStatus =
    HttpResponseStatus.valueOf(405)

  /**
   * HTTP 503 status instance
   */
  private static readonly serviceUnavailable: HttpResponseStatus =
    HttpResponseStatus.valueOf(503)

  /**
   * JSON content type header value
   */
  private static readonly jsonType: string = 'application/json'

  /**
   * Prometheus text exposition content type header value
   */
  private static readonly prometheusType: string =
    'text/plain; version=0.0.4; charset=utf-8'

  /**
   * Static liveness response
   */
  public static readonly live: ProbeReply = new ProbeReply(
    HttpResponseStatus.OK,
    ProbeReply.jsonType,
    '{"status":"ok"}\n',
    null,
  )

  /**
   * Static not found response
   */
  public static readonly notFound: ProbeReply = new ProbeReply(
    HttpResponseStatus.NOT_FOUND,
    ProbeReply.jsonType,
    '{"status":"not found"}\n',
    null,
  )

  /**
   * Static method not allowed response
   */
  public static readonly disallowed: ProbeReply = new ProbeReply(
    ProbeReply.methodNotAllowed,
    ProbeReply.jsonType,
    '{"status":"method not allowed"}\n',
    'GET, HEAD',
  )

  /**
   * HTTP status code and phrase
   */
  public readonly status: HttpResponseStatus

  /**
   * MIME type header value
   */
  public readonly contentType: string

  /**
   * UTF-8 response body text
   */
  public readonly body: string

  /**
   * Allowed methods header value, or null
   */
  public readonly allow: string | null

  /**
   * @param status HTTP status code and phrase
   * @param contentType MIME type header value
   * @param body UTF-8 response body text
   * @param allow allowed methods header value, or null
   */
  private constructor(
    status: HttpResponseStatus,
    contentType: string,
    body: string,
    allow: string | null,
  ) {
    this.status = status
    this.contentType = contentType
    this.body = body
    this.allow = allow
  }

  /**
   * Builds a readiness JSON response
   * @param ready whether every check passed
   * @param checks per-check outcomes
   */
  public static readiness(
    ready: boolean,
    checks: Readonly<Record<string, boolean>>,
  ): ProbeReply {
    return new ProbeReply(
      ready ? HttpResponseStatus.OK : ProbeReply.serviceUnavailable,
      ProbeReply.jsonType,
      `${JSON.stringify({ status: ready ? 'ok' : 'unready', checks })}\n`,
      null,
    )
  }

  /**
   * Builds a Prometheus text exposition response
   * @param body rendered metrics text
   */
  public static metrics(body: string): ProbeReply {
    return new ProbeReply(
      HttpResponseStatus.OK,
      ProbeReply.prometheusType,
      body,
      null,
    )
  }
}
