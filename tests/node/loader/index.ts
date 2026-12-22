import {
  createRequire,
  type LoadFnOutput,
  type LoadHookSync,
  type ResolveFnOutput,
  type ResolveHookSync,
} from 'node:module'
import { fileURLToPath } from 'node:url'
import type * as typescript from 'typescript'

/**
 * Lets Node run tests written for Bun
 * @class
 */
export class TestLoader {
  /**
   * Node modules that stand in for Bun's
   */
  private static readonly modules: ReadonlyMap<string, string> = new Map<
    string,
    string
  >([
    ['bun', new URL('../bun/index.ts', import.meta.url).href],
    ['bun:test', new URL('../suite/index.ts', import.meta.url).href],
    ['bun:jsc', 'node:v8'],
  ])

  /**
   * Test files that use the Bun global
   */
  private static readonly global = /\bBun\./

  /**
   * Files with decorators, which Node can't run
   */
  private static readonly decorated = /^\s*@[a-z]/m

  /**
   * Swaps a Bun module for its stand-in
   */
  public readonly resolve: ResolveHookSync

  /**
   * Readies a TypeScript file for Node
   */
  public readonly load: LoadHookSync

  /**
   * TypeScript, or null before the first decorator
   */
  private compiler: typeof typescript | null

  /**
   * Starts with no compiler loaded
   */
  public constructor() {
    this.compiler = null
    this.resolve = (specifier, context, next): ResolveFnOutput => {
      const url = TestLoader.modules.get(specifier)
      return url === undefined
        ? next(specifier, context)
        : { url, shortCircuit: true }
    }
    this.load = (url, context, next): LoadFnOutput => {
      const loaded = next(url, context)
      if (loaded.format !== 'module-typescript') return loaded

      return this.prepare(url, loaded)
    }
  }

  /**
   * Hands a test file its Bun and compiles decorators away
   * @param url the file
   * @param loaded what Node read
   */
  private prepare(url: string, loaded: LoadFnOutput): LoadFnOutput {
    const { source } = loaded
    if (source === undefined) return loaded

    const text =
      typeof source === 'string' ? source : new TextDecoder().decode(source)
    const wanted = url.includes('/tests/') && TestLoader.global.test(text)
    const whole = wanted ? `import { Bun } from 'bun';${text}` : text
    if (!TestLoader.decorated.test(text)) return { ...loaded, source: whole }

    return {
      format: 'module',
      source: this.compile(fileURLToPath(url), whole),
      shortCircuit: true,
    }
  }

  /**
   * Compiles one file on its own
   * @param fileName where it lives
   * @param text its source
   */
  private compile(fileName: string, text: string): string {
    this.compiler ??= createRequire(import.meta.url)(
      'typescript',
    ) as typeof typescript
    const { ModuleKind, ScriptTarget, transpileModule } = this.compiler

    return transpileModule(text, {
      fileName,
      compilerOptions: {
        target: ScriptTarget.ES2024,
        module: ModuleKind.ESNext,
        verbatimModuleSyntax: true,
        inlineSourceMap: true,
      },
    }).outputText
  }
}
