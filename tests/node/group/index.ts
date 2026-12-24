import { describe, test } from 'node:test'

/**
 * Body of a test
 */
export type TestBody = (...row: unknown[]) => void | Promise<void>

/**
 * Time limit in milliseconds, on its own or in an object
 */
export type TestLimit = number | { readonly timeout?: number }

/**
 * Names a test and gives it a body
 */
export type TestCall = (name: string, body: TestBody, limit?: TestLimit) => void

/**
 * Bun's extra ways to declare a test
 */
export type TestVariants = {
  /**
   * Runs it for every row
   */
  readonly each: (rows: readonly unknown[]) => TestCall

  /**
   * Leaves it out
   */
  readonly skipIf: (skipped: boolean) => TestCall
}

/**
 * Bun's way of declaring tests on top of Node's
 * @class
 */
export class TestGroup {
  /**
   * Time limit Bun gives a test
   */
  private static readonly timeout: number = 5000

  /**
   * Declares a test
   */
  public readonly test: TestCall & TestVariants

  /**
   * Declares a group of tests
   */
  public readonly describe: TestCall & TestVariants

  /**
   * Puts Bun's variants on both
   */
  public constructor() {
    this.test = Object.assign(this.tester(false), {
      each: (rows: readonly unknown[]): TestCall =>
        TestGroup.table(this.tester(false), rows),
      skipIf: (skipped: boolean): TestCall => this.tester(skipped),
    })
    this.describe = Object.assign(this.grouper(false), {
      each: (rows: readonly unknown[]): TestCall =>
        TestGroup.table(this.grouper(false), rows),
      skipIf: (skipped: boolean): TestCall => this.grouper(skipped),
    })
  }

  /**
   * Declares single tests
   * @param skip whether to leave them out
   */
  private tester(skip: boolean): TestCall {
    return (name: string, body: TestBody, limit?: TestLimit): void => {
      const chosen = typeof limit === 'number' ? limit : limit?.timeout
      const timeout = chosen ?? TestGroup.timeout
      void test(name, { skip, timeout }, () => TestGroup.hold(body, timeout))
    }
  }

  /**
   * Keeps Node running while a test waits
   * @param body the test
   * @param timeout longest it may take
   */
  private static async hold(body: TestBody, timeout: number): Promise<void> {
    const held = setTimeout((): void => undefined, timeout)
    try {
      await body()
    } finally {
      clearTimeout(held)
    }
  }

  /**
   * Declares groups
   * @param skip whether to leave them out
   */
  private grouper(skip: boolean): TestCall {
    return (name: string, body: TestBody): void => {
      void describe(name, { skip }, () => body())
    }
  }

  /**
   * Declares a test or a group for every row
   * @param declare declares one of them
   * @param rows arguments for each run
   */
  private static table(declare: TestCall, rows: readonly unknown[]): TestCall {
    return (name: string, body: TestBody, limit?: TestLimit): void => {
      for (const row of rows) {
        const values: readonly unknown[] = Array.isArray(row) ? row : [row]
        declare(`${name} ${String(values[0])}`, () => body(...values), limit)
      }
    }
  }
}
