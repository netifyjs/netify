import { HttpHeaders } from '../../headers/index.ts'
import { HttpContent, type ContentSource } from '../content/index.ts'

/**
 * Final body chunk, which can also carry trailers
 * @class
 */
export class LastHttpContent extends HttpContent {
  /**
   * Headers sent after a chunked body
   */
  public readonly trailers: HttpHeaders

  /**
   * Builds the final chunk, empty by default
   * @param content last bytes of the body
   * @param trailers trailing headers, none by default
   */
  public constructor(
    content: ContentSource = new Uint8Array(0),
    trailers: HttpHeaders = new HttpHeaders(),
  ) {
    super(content)

    this.trailers = trailers
  }
}
