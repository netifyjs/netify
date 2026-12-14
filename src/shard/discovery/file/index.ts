import { Runtime } from '../../../runtime/index.ts'
import { DiscoveryAdapter, type ListedShard } from '../adapter/index.ts'

/**
 * Settings for FileDiscovery
 */
export type FileDiscoveryOptions = {
  /**
   * JSON file holding a list of `{ id, address }`
   */
  readonly path: string

  /**
   * Milliseconds a shard keeps serving after it last saw itself, 10000 by default
   */
  readonly lease?: number
}

/**
 * Reads the shards from a JSON file that's rewritten as they change
 * @class
 */
export class FileDiscovery extends DiscoveryAdapter {
  /**
   * Where the list lives
   */
  private readonly path: string

  /**
   * @param options path and lease
   */
  public constructor(options: FileDiscoveryOptions) {
    super(options.lease ?? 10000)

    this.path = options.path
  }

  /**
   * Reads the file again
   */
  protected async list(): Promise<readonly ListedShard[]> {
    let parsed: unknown
    try {
      parsed = await Runtime.current.readJsonFile(this.path)
    } catch (cause) {
      throw new Error('Shard list is unreadable', { cause })
    }

    if (!Array.isArray(parsed)) throw new Error('Shard list is invalid')

    return parsed.map((entry: unknown): ListedShard => {
      if (typeof entry !== 'object' || entry === null) {
        throw new Error('Shard list is invalid')
      }

      return {
        id: 'id' in entry ? entry.id : null,
        address: 'address' in entry ? entry.address : null,
      }
    })
  }
}
