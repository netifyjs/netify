import { ByteBuf } from '../../../../buffer/index.ts'
import { HttpHeaders } from '../../headers/index.ts'
import { HttpContent, type ContentSource } from '../content/index.ts'

/**
 * Final body chunk, which can also carry trailers
 * @class
 */
export class LastHttpContent extends HttpContent {
  /**
   * Shared immutable empty final chunk with no trailers
   */
  public static readonly emptyLast: LastHttpContent =
    LastHttpContent.createEmpty()

  /**
   * Stored trailers, created lazily on first access
   */
  private trailersStore: HttpHeaders | null

  /**
   * Whether trailers access returns a fresh headers map without mutating this instance
   */
  private readonly shared: boolean

  /**
   * Builds the final chunk, empty by default
   * @param content last bytes of the body
   * @param trailers trailing headers, none by default
   * @param shared marks the shared empty singleton
   */
  public constructor(
    content: ContentSource = HttpContent.empty,
    trailers?: HttpHeaders,
    shared = false,
  ) {
    super(content)

    this.trailersStore = trailers ?? null
    this.shared = shared
  }

  /**
   * Builds the immutable shared empty final chunk
   */
  private static createEmpty(): LastHttpContent {
    return new LastHttpContent(
      new ByteBuf(HttpContent.empty, 0, 0),
      undefined,
      true,
    )
  }

  /**
   * Headers sent after a chunked body
   */
  public get trailers(): HttpHeaders {
    if (this.shared) return new HttpHeaders()

    this.trailersStore ??= new HttpHeaders()
    return this.trailersStore
  }

  /**
   * Existing trailers without allocating an empty instance, or null
   */
  public get rawTrailers(): HttpHeaders | null {
    return this.trailersStore
  }
}
