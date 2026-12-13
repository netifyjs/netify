import {
  type KeyObject,
  createCipheriv,
  createDecipheriv,
  createPrivateKey,
  createPublicKey,
  createSecretKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
} from 'node:crypto'

import { dataHeaderSize } from '../packet/index.ts'

/**
 * Raw X25519 keys
 */
export type KeyPair = {
  /**
   * 32 byte public key, safe to hand out
   */
  readonly publicKey: Uint8Array

  /**
   * 32 byte private key, keep it secret
   */
  readonly privateKey: Uint8Array
}

/**
 * Keys for one end of a session
 */
type SessionKeys = {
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
 * Masks a counter into the replay bitset
 */
const replayMask = replayWindow - 1

/**
 * Number of 32-bit words in the replay bitset
 */
const replayWords = replayWindow >>> 5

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
   * Reusable SPKI DER buffer for importing 32 byte X25519 public keys
   */
  private static readonly spki: Buffer = Buffer.from([
    0x30,
    0x2a,
    0x30,
    0x05,
    0x06,
    0x03,
    0x2b,
    0x65,
    0x6e,
    0x03,
    0x21,
    0x00,
    ...new Uint8Array(32),
  ])

  /**
   * Key pair the last private key was imported from, or null
   */
  private static importedPair: KeyPair | null = null

  /**
   * That pair's private key, ready for another exchange
   */
  private static importedKey: KeyObject | null = null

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
   * Highest counter opened, or -1
   */
  private newest: number

  /**
   * Bitset of counters opened behind the newest
   */
  private readonly opened: Uint32Array

  /**
   * Usually built by PacketCipher.derive
   * @param keys send and receive keys
   */
  public constructor(keys: SessionKeys) {
    this.sendKey = createSecretKey(keys.send)
    this.receiveKey = createSecretKey(keys.receive)
    this.counter = 0
    this.nonce = Buffer.alloc(12)
    this.aad = Buffer.alloc(dataHeaderSize)
    this.tag = Buffer.alloc(tagSize)
    this.newest = -1
    this.refusals = 0
    this.opened = new Uint32Array(replayWords)
  }

  /**
   * Replays refused so far
   */
  public get replays(): number {
    return this.refusals
  }

  /**
   * A fresh key pair, for a server with a fixed identity
   */
  public static generateKeyPair(): KeyPair {
    const { privateKey } = generateKeyPairSync('x25519')
    const jwk = privateKey.export({ format: 'jwk' })

    return {
      publicKey: Buffer.from(jwk.x ?? '', 'base64url'),
      privateKey: Buffer.from(jwk.d ?? '', 'base64url'),
    }
  }

  /**
   * Derives session keys
   * @param own local key pair
   * @param theirs their 32 byte public key
   * @param salt binds the keys to this session
   * @param client whether this is the client end
   */
  public static derive(
    own: KeyPair,
    theirs: Uint8Array,
    salt: Uint8Array,
    client: boolean,
  ): PacketCipher {
    let shared: Buffer
    try {
      shared = diffieHellman({
        privateKey: PacketCipher.privateKeyOf(own),
        publicKey: PacketCipher.publicKeyOf(theirs),
      })
    } catch (cause) {
      throw new Error('Key exchange failed', { cause })
    }

    const material = Buffer.from(
      hkdfSync('sha256', shared, salt, 'netify reliable', 64),
    )
    const toServer = material.subarray(0, 32)
    const toClient = material.subarray(32, 64)
    return new PacketCipher(
      client
        ? { send: toServer, receive: toClient }
        : { send: toClient, receive: toServer },
    )
  }

  /**
   * Imports a raw public key
   * @param raw 32 bytes
   */
  private static publicKeyOf(raw: Uint8Array): KeyObject {
    if (raw.length !== 32) throw new RangeError('Key length is invalid')

    PacketCipher.spki.set(raw, 12)
    return createPublicKey({
      /**
       * X25519 SPKI DER bytes
       */
      key: PacketCipher.spki,
      /**
       * Binary DER encoding
       */
      format: 'der',
      /**
       * SubjectPublicKeyInfo layout
       */
      type: 'spki',
    })
  }

  /**
   * Imports a raw key pair as a private key
   * @param pair the raw keys
   */
  private static privateKeyOf(pair: KeyPair): KeyObject {
    const known = PacketCipher.importedKey
    if (known !== null && PacketCipher.importedPair === pair) return known

    const key = createPrivateKey({
      key: {
        kty: 'OKP',
        crv: 'X25519',
        x: Buffer.from(pair.publicKey).toString('base64url'),
        d: Buffer.from(pair.privateKey).toString('base64url'),
      },
      format: 'jwk',
    })
    PacketCipher.importedPair = pair
    PacketCipher.importedKey = key
    return key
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
    const high = Math.floor(counter / 0x1_0000_0000)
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
    cipher.final()

    const sealed = new Uint8Array(length + PacketCipher.overhead)
    sealed.set(aad, 0)
    sealed[dataHeaderSize] = b0
    sealed[dataHeaderSize + 1] = b1
    sealed[dataHeaderSize + 2] = b2
    sealed[dataHeaderSize + 3] = b3
    sealed[dataHeaderSize + 4] = b4
    sealed[dataHeaderSize + 5] = b5
    sealed[dataHeaderSize + 6] = b6
    sealed[dataHeaderSize + 7] = b7
    if (body !== null) sealed.set(body, dataHeaderSize + counterSize)
    sealed.set(cipher.getAuthTag(), sealed.length - tagSize)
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
    if (high !== 0) {
      this.refusals += 1
      return null
    }

    const b4 = packet[dataHeaderSize + 4] ?? 0
    const b5 = packet[dataHeaderSize + 5] ?? 0
    const b6 = packet[dataHeaderSize + 6] ?? 0
    const b7 = packet[dataHeaderSize + 7] ?? 0
    const low = ((b4 << 24) | (b5 << 16) | (b6 << 8) | b7) >>> 0
    if (low >= PacketCipher.maxCounter) {
      this.refusals += 1
      return null
    }

    const counter = low
    if (!this.canAdmit(counter)) {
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

    this.admit(counter)
    return body
  }

  /**
   * Whether a counter falls inside the open replay window without changing state
   * @param counter the sender's packet counter
   */
  private canAdmit(counter: number): boolean {
    const newest = this.newest
    if (counter > newest) return true
    if (newest - counter >= replayWindow) return false

    const slot = counter & replayMask
    return ((this.opened[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0
  }

  /**
   * Marks a counter used, false for a repeat
   * @param counter the sender's packet counter
   */
  private admit(counter: number): boolean {
    const opened = this.opened
    const newest = this.newest
    const slot = counter & replayMask
    const word = slot >>> 5
    const bit = 1 << (slot & 31)
    if (counter <= newest) {
      if (
        newest - counter >= replayWindow ||
        ((opened[word] ?? 0) & bit) !== 0
      ) {
        return false
      }

      opened[word] = (opened[word] ?? 0) | bit
      return true
    }

    if (counter - newest >= replayWindow) {
      opened.fill(0)
    } else {
      for (let skipped = newest + 1; skipped < counter; skipped++) {
        const skippedSlot = skipped & replayMask
        const skippedWord = skippedSlot >>> 5
        opened[skippedWord] =
          (opened[skippedWord] ?? 0) & ~(1 << (skippedSlot & 31))
      }
    }

    opened[word] = (opened[word] ?? 0) | bit
    this.newest = counter
    return true
  }
}
