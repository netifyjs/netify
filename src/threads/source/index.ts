import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

/**
 * Finds the script connection threads run
 * @class
 */
export class ThreadSource {
  /**
   * The one everybody uses
   */
  public static readonly shared: ThreadSource = new ThreadSource()

  /**
   * What to start threads with, or null
   */
  private found: string | null

  /**
   * Kept private, use ThreadSource.shared
   */
  private constructor() {
    this.found = null
  }

  /**
   * Path of the script, or the script itself in a bundled server
   */
  public async find(): Promise<string> {
    this.found ??= ThreadSource.beside() ?? (await ThreadSource.inlined())
    return this.found
  }

  /**
   * Script that came with the package, or null
   */
  private static beside(): string | null {
    const { url } = import.meta
    if (!URL.canParse(url)) return null

    const extension = url.slice(url.lastIndexOf('.'))
    const script = new URL(`../script/index${extension}`, url)
    if (script.protocol !== 'file:') return null

    const path = fileURLToPath(script)
    return existsSync(path) ? path : null
  }

  /**
   * Script packed into one string
   */
  private static async inlined(): Promise<string> {
    const { source } = await import('../bundle/index.ts')
    return `data:text/javascript,${encodeURIComponent(source)}`
  }
}
