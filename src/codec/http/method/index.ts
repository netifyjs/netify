/**
 * An HTTP method such as GET or POST
 * @class
 */
export class HttpMethod {
  /**
   * Standard methods, so of() can hand back the shared instance
   */
  private static readonly known: Map<string, HttpMethod> = new Map<
    string,
    HttpMethod
  >()

  /**
   * GET
   */
  public static readonly GET: HttpMethod = HttpMethod.register('GET')

  /**
   * HEAD, which never has a response body
   */
  public static readonly HEAD: HttpMethod = HttpMethod.register('HEAD')

  /**
   * POST
   */
  public static readonly POST: HttpMethod = HttpMethod.register('POST')

  /**
   * PUT
   */
  public static readonly PUT: HttpMethod = HttpMethod.register('PUT')

  /**
   * DELETE
   */
  public static readonly DELETE: HttpMethod = HttpMethod.register('DELETE')

  /**
   * PATCH
   */
  public static readonly PATCH: HttpMethod = HttpMethod.register('PATCH')

  /**
   * OPTIONS
   */
  public static readonly OPTIONS: HttpMethod = HttpMethod.register('OPTIONS')

  /**
   * TRACE
   */
  public static readonly TRACE: HttpMethod = HttpMethod.register('TRACE')

  /**
   * CONNECT, used to open a tunnel
   */
  public static readonly CONNECT: HttpMethod = HttpMethod.register('CONNECT')

  /**
   * Name as sent, case sensitive
   */
  public readonly name: string

  /**
   * Builds a method, throwing if the name isn't a valid token
   * @param name such as GET
   */
  public constructor(name: string) {
    if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(name)) {
      throw new TypeError('Method is invalid')
    }

    this.name = name
  }

  /**
   * Returns the shared instance for a standard method, or a new one
   * @param name as read off the wire
   */
  public static of(name: string): HttpMethod {
    return HttpMethod.known.get(name) ?? new HttpMethod(name)
  }

  /**
   * Builds a standard method and adds it to the lookup
   * @param name standard method name
   */
  private static register(name: string): HttpMethod {
    const method = new HttpMethod(name)

    HttpMethod.known.set(name, method)
    return method
  }

  /**
   * Name as sent
   */
  public toString(): string {
    return this.name
  }
}
