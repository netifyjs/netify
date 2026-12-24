/**
 * Module that workers and threads load before their script
 * @class
 */
export class RuntimePreload {
  /**
   * Env var with the path of the module
   */
  public static readonly variable: string = 'NETIFY_PRELOAD'

  /**
   * The one for this process
   */
  public static readonly shared: RuntimePreload = new RuntimePreload()

  /**
   * Path of the module, or null
   */
  public get path(): string | null {
    const path = process.env[RuntimePreload.variable] ?? ''
    return path === '' ? null : path
  }
}
