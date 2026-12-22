import { type ExpectationResult, expect } from 'expect'

expect.extend({
  /**
   * Checks how some text begins
   * @param received the text
   * @param start how it should begin
   */
  toStartWith: (received: string, start: string): ExpectationResult => ({
    pass: received.startsWith(start),
    message: (): string => `Expected ${received} to start with ${start}`,
  }),
  /**
   * Checks for a function
   * @param received anything
   */
  toBeFunction: (received: unknown): ExpectationResult => ({
    pass: typeof received === 'function',
    message: (): string => `Expected a function, got ${typeof received}`,
  }),
})

/**
 * Bun's expect, which takes a note as well
 * @param received value to check
 */
export const expectOn = (received: unknown): ReturnType<typeof expect> =>
  expect(received)
