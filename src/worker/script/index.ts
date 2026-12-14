import { fileURLToPath } from 'node:url'

/**
 * Resolves worker script paths and file URLs to filesystem paths
 * @class
 */
export class WorkerScript {
  /**
   * Shared singleton instance
   */
  public static readonly shared: WorkerScript = new WorkerScript()

  /**
   * Prevents external instantiation
   */
  private constructor() {
    return
  }

  /**
   * Resolves a script path or URL to a filesystem path
   * @param script entry path or URL
   */
  public resolve(script: string | URL): string {
    if (script instanceof URL) {
      return script.protocol === 'file:' ? fileURLToPath(script) : script.href
    }

    if (script.startsWith('file://')) return fileURLToPath(script)

    return script
  }
}
