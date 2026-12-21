import { afterEach, describe, expect, spyOn, test } from 'bun:test'

import { ConsoleLogger } from '../../src/logger/index.ts'

describe('ConsoleLogger', (): void => {
  afterEach((): void => {
    spyOn(console, 'debug').mockRestore()
    spyOn(console, 'warn').mockRestore()
  })

  test('skips debug lines by default and keeps warnings', (): void => {
    const debug = spyOn(console, 'debug').mockImplementation(
      (): undefined => undefined,
    )
    const warn = spyOn(console, 'warn').mockImplementation(
      (): undefined => undefined,
    )
    const logger = new ConsoleLogger()

    logger.debug({}, 'Message was discarded')
    logger.warn({}, 'Socket failed')

    expect(debug).not.toHaveBeenCalled()
    expect(warn).toHaveBeenCalledTimes(1)
  })

  test('prints debug lines at debug level and nothing when silent', (): void => {
    const debug = spyOn(console, 'debug').mockImplementation(
      (): undefined => undefined,
    )
    const warn = spyOn(console, 'warn').mockImplementation(
      (): undefined => undefined,
    )

    new ConsoleLogger({ level: 'debug' }).debug({ id: 1 }, 'Read')
    new ConsoleLogger({ level: 'silent' }).warn({}, 'Socket failed')

    expect(debug).toHaveBeenCalledWith('Read', { id: 1 })
    expect(warn).not.toHaveBeenCalled()
  })
})
