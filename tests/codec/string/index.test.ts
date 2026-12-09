import { describe, expect, test } from 'bun:test'

import { StringDecoder, StringEncoder } from '../../../src/codec/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

describe('StringDecoder', (): void => {
  test('decodes in the given encoding', async (): Promise<void> => {
    const utf8 = new Harness(new StringDecoder(), new StringEncoder())
    const latin1 = new Harness(new StringDecoder('latin1'))

    await utf8.feed('héllo ✓', '\uFEFFmark')
    const wide = 'a'.repeat(2000) + 'café 🙂'
    utf8.channel.writeAndFlush('café 🙂')
    utf8.channel.writeAndFlush(wide)
    await utf8.channel.flushed()
    await latin1.feed([0x63, 0x61, 0x66, 0xe9])

    expect<unknown[]>(utf8.recorder.messages).toEqual(['héllo ✓', '\uFEFFmark'])
    expect<string>(utf8.transport.text()).toBe(`café 🙂${wide}`)
    expect<unknown[]>(latin1.recorder.messages).toEqual(['café'])
  })
})
