import { Runtime } from '../../../runtime/index.ts'

/**
 * Tells the ways runtimes serialise values apart
 * @class
 */
export class LinkFormat {
  /**
   * A shard that didn't say
   */
  public static readonly unknown: number = 0

  /**
   * How Bun does it
   */
  public static readonly jsc: number = 1

  /**
   * How Node does it
   */
  public static readonly v8: number = 2

  /**
   * First byte of everything V8 serialises
   */
  private static readonly mark: number = 0xff

  /**
   * The format as it goes in a hello
   */
  public readonly code: number

  /**
   * @param code the format as it goes in a hello
   */
  private constructor(code: number) {
    this.code = code
  }

  /**
   * How this process does it
   */
  public static own(): LinkFormat {
    const [first] = Runtime.current.serialize(null)

    return new LinkFormat(
      first === LinkFormat.mark ? LinkFormat.v8 : LinkFormat.jsc,
    )
  }

  /**
   * Whether values from another shard can be read
   * @param code the other shard's format
   */
  public reads(code: number): boolean {
    return code === LinkFormat.unknown || code === this.code
  }
}
