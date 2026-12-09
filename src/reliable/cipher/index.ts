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
 * AES-256-GCM for data packets, the header stays readable but is authenticated
 * @class
 */
export class PacketCipher {
  /**
   * Bytes each sealed packet grows by
   */
  public static readonly overhead = counterSize + tagSize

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
   * Replayed packets refused
   */
  private refusals: number

  /**
   * Highest counter opened, or -1
   */
  private newest: number

  /**
   * Counters opened behind the newest
   */
  private readonly opened: Uint8Array

  /**
   * Usually built by PacketCipher.derive
   * @param keys send and receive keys
   */
  public constructor(keys: SessionKeys) {
    this.sendKey = createSecretKey(keys.send)
    this.receiveKey = createSecretKey(keys.receive)
    this.counter = 0
    this.nonce = Buffer.alloc(12)
    this.newest = -1
    this.refusals = 0
    this.opened = new Uint8Array(replayWindow)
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
   */
  public seal(packet: Uint8Array): Uint8Array {
    const counter = this.counter
    if (counter >= Number.MAX_SAFE_INTEGER) {
      throw new Error('Packet counter is exhausted')
    }

    this.counter += 1
    const nonce = this.nonce
    nonce.writeUInt32BE(Math.floor(counter / 0x1_0000_0000), 4)
    nonce.writeUInt32BE(counter >>> 0, 8)

    const header = packet.subarray(0, dataHeaderSize)
    const cipher = createCipheriv('aes-256-gcm', this.sendKey, nonce)
    cipher.setAAD(header)
    const body = cipher.update(packet.subarray(dataHeaderSize))
    cipher.final()

    const sealed = new Uint8Array(packet.length + PacketCipher.overhead)
    sealed.set(header, 0)
    sealed.set(nonce.subarray(4), dataHeaderSize)
    sealed.set(body, dataHeaderSize + counterSize)
    sealed.set(cipher.getAuthTag(), sealed.length - tagSize)
    return sealed
  }

  /**
   * Opens a sealed packet's body, or null
   * @param packet a sealed data packet
   */
  public open(packet: Uint8Array): Uint8Array | null {
    if (packet.length < dataHeaderSize + PacketCipher.overhead) return null

    const nonce = this.nonce
    nonce.set(packet.subarray(dataHeaderSize, dataHeaderSize + counterSize), 4)
    const high = nonce.readUInt32BE(4)
    if (high >= 0x20_0000) {
      this.refusals += 1
      return null
    }

    const counter = high * 0x1_0000_0000 + nonce.readUInt32BE(8)
    if (!this.canAdmit(counter)) {
      this.refusals += 1
      return null
    }

    const header = packet.subarray(0, dataHeaderSize)
    const decipher = createDecipheriv('aes-256-gcm', this.receiveKey, nonce)
    decipher.setAAD(header)
    decipher.setAuthTag(packet.subarray(packet.length - tagSize))

    const body = decipher.update(
      packet.subarray(dataHeaderSize + counterSize, packet.length - tagSize),
    )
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

    return (
      newest - counter < replayWindow &&
      this.opened[counter & (replayWindow - 1)] !== 1
    )
  }

  /**
   * Marks a counter used, false for a repeat
   * @param counter the sender's packet counter
   */
  private admit(counter: number): boolean {
    const opened = this.opened
    const newest = this.newest
    const slot = counter & (replayWindow - 1)
    if (counter <= newest) {
      if (newest - counter >= replayWindow || opened[slot] === 1) return false

      opened[slot] = 1
      return true
    }

    if (counter - newest >= replayWindow) {
      opened.fill(0)
    } else {
      for (let skipped = newest + 1; skipped < counter; skipped++) {
        opened[skipped & (replayWindow - 1)] = 0
      }
    }

    opened[slot] = 1
    this.newest = counter
    return true
  }
}
