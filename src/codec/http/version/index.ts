/**
 * An HTTP version like HTTP/1.1
 * @class
 */
export class HttpVersion {
  /**
   * HTTP/1.0, closes after each response by default
   */
  public static readonly HTTP_1_0: HttpVersion = new HttpVersion(1, 0)

  /**
   * HTTP/1.1, keeps connections open by default
   */
  public static readonly HTTP_1_1: HttpVersion = new HttpVersion(1, 1)

  /**
   * The 1 in HTTP/1.1
   */
  public readonly major: number

  /**
   * The second 1 in HTTP/1.1
   */
  public readonly minor: number

  /**
   * Formatted as it goes on the wire
   */
  public readonly text: string

  /**
   * Builds a version from its two numbers
   * @param major number before the dot
   * @param minor number after the dot
   */
  public constructor(major: number, minor: number) {
    this.major = major
    this.minor = minor
    this.text = `HTTP/${String(major)}.${String(minor)}`
  }

  /**
   * Parses something like HTTP/1.1, reusing the shared instances where it can
   * @param text version as read off the wire
   */
  public static parse(text: string): HttpVersion | null {
    if (text === HttpVersion.HTTP_1_1.text) return HttpVersion.HTTP_1_1
    if (text === HttpVersion.HTTP_1_0.text) return HttpVersion.HTTP_1_0

    const match = /^HTTP\/(\d)\.(\d)$/.exec(text)
    if (match === null) return null

    const major = Number(match[1])
    const minor = Number(match[2])
    if (major === 1 && minor === 1) return HttpVersion.HTTP_1_1
    if (major === 1 && minor === 0) return HttpVersion.HTTP_1_0
    return new HttpVersion(major, minor)
  }

  /**
   * True from HTTP/1.1 onwards
   */
  public get keepAliveDefault(): boolean {
    return this.major > 1 || (this.major === 1 && this.minor >= 1)
  }

  /**
   * Wire format, such as HTTP/1.0
   */
  public toString(): string {
    return this.text
  }
}
