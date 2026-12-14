/**
 * Serialises, writes and measures HTTP header lists on the wire
 * @class
 */
export class HeaderWire {
  /**
   * Shared wire formatter instance
   */
  public static readonly shared: HeaderWire = new HeaderWire()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Formats every header as CRLF-terminated wire lines
   * @param headerNames original header spellings
   * @param values header values aligned with names
   */
  public serialize(
    headerNames: readonly string[],
    values: readonly string[],
  ): string {
    let text = ''
    const length = headerNames.length

    for (let index = 0; index < length; index++) {
      text += `${headerNames[index] ?? ''}: ${values[index] ?? ''}\r\n`
    }

    return text
  }

  /**
   * Writes every header directly into an ASCII wire buffer
   * @param headerNames original header spellings
   * @param values header values aligned with names
   * @param target buffer receiving the bytes
   * @param offset where to start
   */
  public write(
    headerNames: readonly string[],
    values: readonly string[],
    target: Uint8Array,
    offset: number,
  ): number {
    let cursor = offset
    const length = headerNames.length

    for (let index = 0; index < length; index++) {
      const name = headerNames[index] ?? ''
      for (let char = 0; char < name.length; char++) {
        target[cursor++] = name.charCodeAt(char)
      }

      target[cursor++] = 0x3a
      target[cursor++] = 0x20

      const value = values[index] ?? ''
      for (let char = 0; char < value.length; char++) {
        target[cursor++] = value.charCodeAt(char)
      }

      target[cursor++] = 0x0d
      target[cursor++] = 0x0a
    }

    return cursor
  }

  /**
   * Exact ASCII wire byte length of every header, or -1 if non-ASCII is present
   * @param headerNames original header spellings
   * @param values header values aligned with names
   */
  public measure(
    headerNames: readonly string[],
    values: readonly string[],
  ): number {
    let total = 0
    const length = headerNames.length

    for (let index = 0; index < length; index++) {
      const value = values[index] ?? ''
      for (let char = 0; char < value.length; char++) {
        if (value.charCodeAt(char) > 0x7f) return -1
      }

      total += (headerNames[index]?.length ?? 0) + value.length + 4
    }

    return total
  }
}
