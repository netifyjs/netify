import {
  type KeyObject,
  createCipheriv,
  createDecipheriv,
  createSecretKey,
} from 'node:crypto'

import { ByteBuf } from '../../buffer/index.ts'
import type { Channel } from '../../channel/index.ts'

/**
 * Seals and opens the frames one shard sends another
 * @class
 */
export class LinkCipher {
  /**
   * Bytes sealing adds to a frame
   */
  public static readonly overhead: number = 16

  /**
   * Maximum AES-256-GCM invocations allowed under one key
   */
  public static readonly maxCounter: number = 0xffff_ffff

  /**
   * Bytes in a nonce
   */
  private static readonly nonceSize: number = 12

  /**
   * Sealed frames up to this size stage next to their length
   */
  private static readonly stagedBelow: number = 4092

  /**
   * Shared by both ends of the connection
   */
  private readonly key: KeyObject

  /**
   * Frame counter for nonces
   */
  private readonly nonce: Buffer

  /**
   * Reused authentication tag buffer for opening frames
   */
  private readonly tag: Buffer

  /**
   * Frames sealed or opened so far
   */
  private counter: number

  /**
   * Starts at frame zero
   * @param key 32 bytes both ends derived
   */
  public constructor(key: Uint8Array) {
    this.key = createSecretKey(key)
    this.nonce = Buffer.alloc(LinkCipher.nonceSize)
    this.tag = Buffer.alloc(LinkCipher.overhead)
    this.counter = 0
  }

  /**
   * Encrypts and tags a frame, reserving leading bytes for a frame prefix
   * @param bytes the frame
   * @param lead bytes that go in front of it, or null
   * @param prefix leading bytes to leave free at the start of the output
   */
  public seal(
    bytes: Uint8Array,
    lead: Uint8Array | null = null,
    prefix = 0,
  ): Uint8Array {
    const cipher = createCipheriv('aes-256-gcm', this.key, this.next())
    const front = lead === null ? null : cipher.update(lead)
    const sealed = cipher.update(bytes)
    cipher.final()
    const tag = cipher.getAuthTag()
    const leadLength = front === null ? 0 : front.length
    const output = new Uint8Array(
      prefix + leadLength + sealed.length + tag.length,
    )

    let cursor = prefix
    if (front !== null) {
      output.set(front, cursor)
      cursor += leadLength
    }

    output.set(sealed, cursor)
    output.set(tag, cursor + sealed.length)
    return output
  }

  /**
   * Encrypts a frame and stages length prefix, ciphertext and tag straight onto a channel
   * @param channel outbound channel for the framed bytes
   * @param bytes the frame payload
   * @param lead leading bytes to encrypt first, or null
   */
  public sealTo(
    channel: Channel,
    bytes: Uint8Array,
    lead: Uint8Array | null = null,
  ): void {
    const cipher = createCipheriv('aes-256-gcm', this.key, this.next())
    const front = lead === null ? null : cipher.update(lead)
    const sealed = cipher.update(bytes)
    cipher.final()
    const tag = cipher.getAuthTag()
    const leadLength = front === null ? 0 : front.length
    const frameSize = leadLength + sealed.length + tag.length

    if (frameSize <= LinkCipher.stagedBelow) {
      const offset = channel.reserve(4 + frameSize)
      if (offset >= 0) {
        const target = channel.stagingBuffer
        target[offset] = frameSize >>> 24
        target[offset + 1] = (frameSize >>> 16) & 0xff
        target[offset + 2] = (frameSize >>> 8) & 0xff
        target[offset + 3] = frameSize & 0xff
        let cursor = offset + 4
        if (front !== null) {
          ByteBuf.copyBytes(front, 0, target, cursor, leadLength)
          cursor += leadLength
        }

        ByteBuf.copyBytes(sealed, 0, target, cursor, sealed.length)
        ByteBuf.copyBytes(tag, 0, target, cursor + sealed.length, tag.length)
        channel.commit()
        channel.flushDirect()
        return
      }
    }

    const headSize = 4 + leadLength
    const headOffset = channel.reserve(headSize)
    if (headOffset >= 0) {
      const target = channel.stagingBuffer
      target[headOffset] = frameSize >>> 24
      target[headOffset + 1] = (frameSize >>> 16) & 0xff
      target[headOffset + 2] = (frameSize >>> 8) & 0xff
      target[headOffset + 3] = frameSize & 0xff
      if (front !== null) {
        ByteBuf.copyBytes(front, 0, target, headOffset + 4, leadLength)
      }

      channel.commit()
    } else {
      const head = new Uint8Array(headSize)
      head[0] = frameSize >>> 24
      head[1] = (frameSize >>> 16) & 0xff
      head[2] = (frameSize >>> 8) & 0xff
      head[3] = frameSize & 0xff
      if (front !== null) head.set(front, 4)
      channel.queueOutbound(head)
    }

    channel.queueOutbound(sealed)

    const tagOffset = channel.reserve(tag.length)
    if (tagOffset >= 0) {
      ByteBuf.copyBytes(tag, 0, channel.stagingBuffer, tagOffset, tag.length)
      channel.commit()
    } else {
      channel.queueOutbound(tag)
    }

    channel.flushDirect()
  }

  /**
   * Decrypts the next frame, or null
   * @param bytes a sealed frame
   */
  public open(bytes: Uint8Array): Uint8Array | null {
    const size = bytes.length - LinkCipher.overhead
    if (size < 0) return null

    const tag = this.tag
    for (let index = 0; index < LinkCipher.overhead; index++) {
      tag[index] = bytes[size + index] ?? 0
    }

    const decipher = createDecipheriv('aes-256-gcm', this.key, this.next())
    decipher.setAuthTag(tag)
    const opened = decipher.update(bytes.subarray(0, size))
    try {
      decipher.final()
    } catch {
      return null
    }

    return opened
  }

  /**
   * The nonce for the next frame
   */
  private next(): Buffer {
    const counter = this.counter
    if (counter >= LinkCipher.maxCounter) {
      throw new Error('Frame counter is exhausted')
    }

    this.counter += 1
    const nonce = this.nonce
    const high = Math.floor(counter / 0x1_0000_0000)
    const low = counter >>> 0
    nonce.writeUInt32BE(high, 4)
    nonce.writeUInt32BE(low, 8)
    return nonce
  }
}
