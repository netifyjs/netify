import protobuf from 'protobufjs'
import { describe, expect, test } from 'bun:test'
import { Packr } from 'msgpackr'

import { ByteBuf } from '../../../src/buffer/index.ts'
import { MessagePackCodec, ProtobufCodec } from '../../../src/codec/index.ts'
import { DecoderError } from '../../../src/error/index.ts'
import { Harness } from '../../fixtures/harness/index.ts'

/**
 * A player position like a game would send
 */
type Move = {
  /**
   * Which player
   */
  readonly id: number

  /**
   * Where they are now
   */
  readonly x: number

  /**
   * And the other axis
   */
  readonly y: number
}

/**
 * Spots a move among other outbound messages
 * @param message whatever is being written
 */
const isMove = (message: unknown): message is Move =>
  typeof message === 'object' && message !== null && 'id' in message

const move: Move = { id: 7, x: 1.5, y: -2.25 }

describe('ProtobufCodec', (): void => {
  test('round trips a message', async (): Promise<void> => {
    const type = new protobuf.Type('Move')
      .add(new protobuf.Field('id', 1, 'uint32'))
      .add(new protobuf.Field('x', 2, 'float'))
      .add(new protobuf.Field('y', 3, 'float'))
    new protobuf.Root().add(type)
    const harness = new Harness(new ProtobufCodec<Move>(type, isMove))

    harness.channel.writeAndFlush(move)
    await harness.channel.flushed()
    await harness.feed(Uint8Array.from(harness.transport.written()))

    expect<unknown>(harness.recorder.messages[0]).toMatchObject(move)
  })
})

describe('MessagePackCodec', (): void => {
  test('round trips a message and lets bytes through', async (): Promise<void> => {
    const harness = new Harness(
      new MessagePackCodec<Move>(new Packr({ useRecords: true }), isMove),
    )

    harness.channel.writeAndFlush(move)
    await harness.channel.flushed()
    const encoded = Uint8Array.from(harness.transport.written())
    await harness.feed(encoded)
    harness.channel.writeAndFlush(ByteBuf.fromString('raw'))
    await harness.channel.flushed()

    expect<unknown[]>(harness.recorder.messages).toEqual([move])
    expect<string>(harness.transport.text().slice(-3)).toBe('raw')
  })

  test('refuses values of the wrong shape', async (): Promise<void> => {
    const packer = new Packr({ useRecords: true })
    const harness = new Harness(new MessagePackCodec<Move>(packer, isMove))

    await harness.feed(packer.pack(['not', 'a', 'move']))

    expect<unknown[]>(harness.recorder.messages).toEqual([])
    expect<unknown>(harness.recorder.errors[0]).toBeInstanceOf(DecoderError)
  })
})
