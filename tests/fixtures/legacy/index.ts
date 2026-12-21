import type { Socket, UnixSocketListener } from 'bun'

import { deserialize, serialize } from 'bun:jsc'

import type { ShardMessage } from '../../../src/shard/envelope/index.ts'

/**
 * What a shard running 1.4 does on the wire, without a secret
 * @class
 */
export class LegacyShard {
  /**
   * Whole frames other shards sent, handshakes included
   */
  public readonly frames: Uint8Array[]

  /**
   * How it answers a hello
   */
  private readonly answer: Uint8Array

  /**
   * Takes connections in
   */
  private readonly server: UnixSocketListener<undefined>

  /**
   * Bytes that aren't a whole frame yet, by connection
   */
  private readonly partial: Map<Socket, Buffer>

  /**
   * @param path its socket
   * @param answer how it answers a hello, a protocol 5 welcome by default
   */
  public constructor(path: string, answer: Uint8Array = Uint8Array.of(5, 5)) {
    this.frames = []
    this.answer = answer
    this.partial = new Map<Socket, Buffer>()
    this.server = Bun.listen({
      unix: path,
      socket: {
        data: (socket: Socket, chunk: Buffer): void => {
          this.take(socket, chunk)
        },
      },
    })
  }

  /**
   * Messages other shards sent in a frame of objects
   */
  public get messages(): ShardMessage[] {
    return this.frames
      .filter((frame: Uint8Array): boolean => frame[0] === 0)
      .flatMap(
        (frame: Uint8Array): ShardMessage[] =>
          deserialize(frame.slice(1)) as ShardMessage[],
      )
  }

  /**
   * Dials a shard and gives back what it says to a hello
   * @param path the shard's socket
   * @param newest highest version byte in the hello
   * @param messages what to send once let in
   */
  public static async dial(
    path: string,
    newest: number,
    messages: readonly ShardMessage[] = [],
  ): Promise<Uint8Array> {
    const heard = Promise.withResolvers<Uint8Array>()
    const socket = await Bun.connect({
      unix: path,
      socket: {
        data: (_: Socket, chunk: Buffer): void => {
          heard.resolve(new Uint8Array(chunk.subarray(4)))
        },
      },
    })
    const nonce = crypto.getRandomValues(new Uint8Array(32))
    socket.write(LegacyShard.framed(Uint8Array.of(1, 5, newest), nonce))
    const reply = await heard.promise
    const body = new Uint8Array(serialize(messages))
    if (messages.length > 0) {
      socket.write(LegacyShard.framed(Uint8Array.of(0), body))
    }

    return reply
  }

  /**
   * Stops listening
   */
  public close(): void {
    this.server.stop(true)
  }

  /**
   * Cuts frames out of what came in and answers hellos
   * @param socket the connection
   * @param chunk its bytes
   */
  private take(socket: Socket, chunk: Buffer): void {
    let rest = Buffer.concat([this.partial.get(socket) ?? Buffer.of(), chunk])
    while (rest.length >= 4 && rest.length >= 4 + rest.readUInt32BE(0)) {
      const size = rest.readUInt32BE(0)
      const frame = new Uint8Array(rest.subarray(4, 4 + size))
      rest = rest.subarray(4 + size)
      this.frames.push(frame)
      if (frame.length === 35 && frame[0] === 1) {
        socket.write(LegacyShard.framed(this.answer, new Uint8Array(0)))
      }
    }

    this.partial.set(socket, rest)
  }

  /**
   * Puts the length in front of a frame
   * @param lead first bytes of the frame
   * @param body the rest of it
   */
  private static framed(lead: Uint8Array, body: Uint8Array): Buffer {
    const length = Buffer.alloc(4)
    length.writeUInt32BE(lead.length + body.length)
    return Buffer.concat([length, lead, body])
  }
}
