import {
  type KeyObject,
  createCipheriv,
  createDecipheriv,
  createSecretKey,
} from 'node:crypto'

import { ByteBuf } from '../../../buffer/bytes/index.ts'
import { dataHeaderSize } from '../../packet/index.ts'
import { ReplayWindow } from '../../replay/index.ts'

/**
 * Keys for one end of a session
 */
export type SessionKeys = {
  /**
   * Encrypts outgoing packets
   */
  readonly send: Buffer

  /**
   * Decrypts incoming packets
   */
  readonly receive: Buffer
}

/**
 * Counter bytes plus the auth tag
 */
const tagSize = 16

/**
 * Bytes for the nonce counter
 */
const counterSize = 8

/**
 * How far behind the newest a counter can land
 */
const replayWindow = 2048

/**
 * AES-256-GCM for data packets, the header stays readable but is authenticated
 * @class
 */
export class PacketCipher {
  /**
   * Bytes each sealed packet grows by
   */
  public static readonly overhead = counterSize + tagSize

  /**
   * Maximum AES-256-GCM invocations allowed under one key
   */
  public static readonly maxCounter = 0xffff_ffff

  /**
   * Shared empty payload for zero-body packets
   */
  private static readonly empty: Uint8Array = new Uint8Array(0)

  /**
   * Encrypts outgoing packets
   */
  private readonly sendKey: KeyObject

  /**
   * Decrypts incoming packets
   */
  private readonly receiveKey: KeyObject

  /**
   * Next nonce counter, never reused under one key
   */
  private counter: number

  /**
   * Reused nonce buffer
   */
  private readonly nonce: Buffer

  /**
   * Reused associated data buffer for packet headers
   */
  private readonly aad: Buffer

  /**
   * Reused authentication tag buffer
   */
  private readonly tag: Buffer

  /**
   * Replayed packets refused
   */
  private refusals: number

  /**
   * Counters opened lately
   */
  private readonly opened: ReplayWindow

  /**
   * Usually built by KeyExchange.derive
   * @param keys send and receive keys
   */
  public constructor(keys: SessionKeys) {
    this.sendKey = createSecretKey(keys.send)
    this.receiveKey = createSecretKey(keys.receive)
    this.counter = 0
    this.nonce = Buffer.alloc(12)
    this.aad = Buffer.alloc(dataHeaderSize)
    this.tag = Buffer.alloc(tagSize)
    this.refusals = 0
    this.opened = new ReplayWindow(replayWindow)
  }

  /**
   * Replays refused so far
   */
  public get replays(): number {
    return this.refusals
  }

  /**
   * Encrypts everything after the header
   * @param packet a plain data packet
   * @param length valid byte count in packet
   */
  public seal(packet: Uint8Array, length: number = packet.length): Uint8Array {
    const counter = this.counter
    if (counter >= PacketCipher.maxCounter) {
      throw new Error('Packet counter is exhausted')
    }

    this.counter += 1
    const nonce = this.nonce
    const high = counter > 0xffff_ffff ? Math.floor(counter / 0x1_0000_0000) : 0
    const low = counter >>> 0
    const b0 = (high >>> 24) & 0xff
    const b1 = (high >>> 16) & 0xff
    const b2 = (high >>> 8) & 0xff
    const b3 = high & 0xff
    const b4 = (low >>> 24) & 0xff
    const b5 = (low >>> 16) & 0xff
    const b6 = (low >>> 8) & 0xff
    const b7 = low & 0xff
    nonce[4] = b0
    nonce[5] = b1
    nonce[6] = b2
    nonce[7] = b3
    nonce[8] = b4
    nonce[9] = b5
    nonce[10] = b6
    nonce[11] = b7

    const aad = this.aad
    for (let index = 0; index < dataHeaderSize; index++) {
      aad[index] = packet[index] ?? 0
    }

    const cipher = createCipheriv('aes-256-gcm', this.sendKey, nonce)
    cipher.setAAD(aad)
    const body =
      length > dataHeaderSize
        ? cipher.update(packet.subarray(dataHeaderSize, length))
        : null
    const final = cipher.final()

    const raw = Buffer.allocUnsafe(length + PacketCipher.overhead)
    const sealed = new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength)
    ByteBuf.copyBytes(aad, 0, sealed, 0, dataHeaderSize)
    sealed[dataHeaderSize] = b0
    sealed[dataHeaderSize + 1] = b1
    sealed[dataHeaderSize + 2] = b2
    sealed[dataHeaderSize + 3] = b3
    sealed[dataHeaderSize + 4] = b4
    sealed[dataHeaderSize + 5] = b5
    sealed[dataHeaderSize + 6] = b6
    sealed[dataHeaderSize + 7] = b7
    if (body !== null) sealed.set(body, dataHeaderSize + counterSize)
    if (final.length > 0) {
      sealed.set(final, dataHeaderSize + counterSize + (body?.length ?? 0))
    }

    ByteBuf.copyBytes(
      cipher.getAuthTag(),
      0,
      sealed,
      sealed.length - tagSize,
      tagSize,
    )
    return sealed
  }

  /**
   * Opens a sealed packet's body, or null
   * @param packet a sealed data packet
   */
  public open(packet: Uint8Array): Uint8Array | null {
    if (packet.length < dataHeaderSize + PacketCipher.overhead) return null

    const b0 = packet[dataHeaderSize] ?? 0
    const b1 = packet[dataHeaderSize + 1] ?? 0
    const b2 = packet[dataHeaderSize + 2] ?? 0
    const b3 = packet[dataHeaderSize + 3] ?? 0
    const high = ((b0 << 24) | (b1 << 16) | (b2 << 8) | b3) >>> 0
    if (high !== 0) return null

    const b4 = packet[dataHeaderSize + 4] ?? 0
    const b5 = packet[dataHeaderSize + 5] ?? 0
    const b6 = packet[dataHeaderSize + 6] ?? 0
    const b7 = packet[dataHeaderSize + 7] ?? 0
    const low = ((b4 << 24) | (b5 << 16) | (b6 << 8) | b7) >>> 0
    if (low >= PacketCipher.maxCounter) return null

    const counter = low
    if (this.opened.refuses(counter)) {
      this.refusals += 1
      return null
    }

    const nonce = this.nonce
    nonce[4] = b0
    nonce[5] = b1
    nonce[6] = b2
    nonce[7] = b3
    nonce[8] = b4
    nonce[9] = b5
    nonce[10] = b6
    nonce[11] = b7

    const aad = this.aad
    for (let index = 0; index < dataHeaderSize; index++) {
      aad[index] = packet[index] ?? 0
    }

    const tagOffset = packet.length - tagSize
    const tag = this.tag
    for (let index = 0; index < tagSize; index++) {
      tag[index] = packet[tagOffset + index] ?? 0
    }

    const decipher = createDecipheriv('aes-256-gcm', this.receiveKey, nonce)
    decipher.setAAD(aad)
    decipher.setAuthTag(tag)

    const bodyStart = dataHeaderSize + counterSize
    const body =
      tagOffset > bodyStart
        ? decipher.update(packet.subarray(bodyStart, tagOffset))
        : PacketCipher.empty
    try {
      decipher.final()
    } catch {
      return null
    }

    this.opened.add(counter)
    return body
  }
}
