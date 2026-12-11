/**
 * An HTTP status code with its reason phrase
 * @class
 */
export class HttpResponseStatus {
  /**
   * Default phrases for the known codes
   */
  private static readonly phrases: Map<number, string> = new Map<
    number,
    string
  >([
    [100, 'Continue'],
    [101, 'Switching Protocols'],
    [200, 'OK'],
    [201, 'Created'],
    [202, 'Accepted'],
    [204, 'No Content'],
    [206, 'Partial Content'],
    [301, 'Moved Permanently'],
    [302, 'Found'],
    [303, 'See Other'],
    [304, 'Not Modified'],
    [307, 'Temporary Redirect'],
    [308, 'Permanent Redirect'],
    [400, 'Bad Request'],
    [401, 'Unauthorized'],
    [403, 'Forbidden'],
    [404, 'Not Found'],
    [405, 'Method Not Allowed'],
    [408, 'Request Timeout'],
    [409, 'Conflict'],
    [411, 'Length Required'],
    [413, 'Request Entity Too Large'],
    [414, 'Request-URI Too Long'],
    [417, 'Expectation Failed'],
    [426, 'Upgrade Required'],
    [429, 'Too Many Requests'],
    [431, 'Request Header Fields Too Large'],
    [500, 'Internal Server Error'],
    [501, 'Not Implemented'],
    [502, 'Bad Gateway'],
    [503, 'Service Unavailable'],
    [504, 'Gateway Timeout'],
    [505, 'HTTP Version Not Supported'],
  ])

  /**
   * Cached instances for standard status codes and phrases
   */
  private static readonly cached: Map<number, HttpResponseStatus> = new Map<
    number,
    HttpResponseStatus
  >()

  /**
   * 100 Continue
   */
  public static readonly CONTINUE: HttpResponseStatus =
    HttpResponseStatus.valueOf(100)

  /**
   * 101 Switching Protocols
   */
  public static readonly SWITCHING_PROTOCOLS: HttpResponseStatus =
    HttpResponseStatus.valueOf(101)

  /**
   * 200 OK
   */
  public static readonly OK: HttpResponseStatus =
    HttpResponseStatus.valueOf(200)

  /**
   * 204 No Content
   */
  public static readonly NO_CONTENT: HttpResponseStatus =
    HttpResponseStatus.valueOf(204)

  /**
   * 304 Not Modified
   */
  public static readonly NOT_MODIFIED: HttpResponseStatus =
    HttpResponseStatus.valueOf(304)

  /**
   * 400 Bad Request
   */
  public static readonly BAD_REQUEST: HttpResponseStatus =
    HttpResponseStatus.valueOf(400)

  /**
   * 403 Forbidden
   */
  public static readonly FORBIDDEN: HttpResponseStatus =
    HttpResponseStatus.valueOf(403)

  /**
   * 404 Not Found
   */
  public static readonly NOT_FOUND: HttpResponseStatus =
    HttpResponseStatus.valueOf(404)

  /**
   * 408 Request Timeout
   */
  public static readonly REQUEST_TIMEOUT: HttpResponseStatus =
    HttpResponseStatus.valueOf(408)

  /**
   * 413 Request Entity Too Large
   */
  public static readonly REQUEST_ENTITY_TOO_LARGE: HttpResponseStatus =
    HttpResponseStatus.valueOf(413)

  /**
   * 414 Request-URI Too Long
   */
  public static readonly REQUEST_URI_TOO_LONG: HttpResponseStatus =
    HttpResponseStatus.valueOf(414)

  /**
   * 426 Upgrade Required
   */
  public static readonly UPGRADE_REQUIRED: HttpResponseStatus =
    HttpResponseStatus.valueOf(426)

  /**
   * 500 Internal Server Error
   */
  public static readonly INTERNAL_SERVER_ERROR: HttpResponseStatus =
    HttpResponseStatus.valueOf(500)

  /**
   * 431 Request Header Fields Too Large
   */
  public static readonly REQUEST_HEADER_FIELDS_TOO_LARGE: HttpResponseStatus =
    HttpResponseStatus.valueOf(431)

  /**
   * 501 Not Implemented
   */
  public static readonly NOT_IMPLEMENTED: HttpResponseStatus =
    HttpResponseStatus.valueOf(501)

  /**
   * 505 HTTP Version Not Supported
   */
  public static readonly HTTP_VERSION_NOT_SUPPORTED: HttpResponseStatus =
    HttpResponseStatus.valueOf(505)

  /**
   * Three digit code
   */
  public readonly code: number

  /**
   * Text that follows the code, such as Not Found
   */
  public readonly reasonPhrase: string

  /**
   * Builds a status, throwing on a bad code or a phrase with control characters
   * @param code between 100 and 999
   * @param reasonPhrase text after the code
   */
  public constructor(code: number, reasonPhrase: string) {
    if (!Number.isInteger(code) || code < 100 || code > 999) {
      throw new RangeError('Status code is invalid')
    }

    for (let index = 0; index < reasonPhrase.length; index++) {
      const char = reasonPhrase.charCodeAt(index)
      if ((char < 0x20 && char !== 0x09) || char === 0x7f) {
        throw new TypeError('Reason phrase is invalid')
      }
    }

    this.code = code
    this.reasonPhrase = reasonPhrase
  }

  /**
   * Builds a status, with the usual phrase by default
   * @param code three digit code
   * @param reasonPhrase overrides the default phrase
   */
  public static valueOf(
    code: number,
    reasonPhrase?: string,
  ): HttpResponseStatus {
    const standard = HttpResponseStatus.phrases.get(code)
    if (
      standard !== undefined &&
      (reasonPhrase === undefined || reasonPhrase === standard)
    ) {
      let status = HttpResponseStatus.cached.get(code)
      if (status === undefined) {
        status = new HttpResponseStatus(code, standard)
        HttpResponseStatus.cached.set(code, status)
      }

      return status
    }

    const phrase = reasonPhrase ?? standard ?? 'Unknown'
    return new HttpResponseStatus(code, phrase)
  }

  /**
   * True for 1xx codes
   */
  public get isInformational(): boolean {
    return this.code >= 100 && this.code < 200
  }

  /**
   * Formatted like 404 Not Found
   */
  public toString(): string {
    return `${String(this.code)} ${this.reasonPhrase}`
  }
}
