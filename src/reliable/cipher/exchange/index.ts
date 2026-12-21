import {
  type KeyObject,
  createPrivateKey,
  createPublicKey,
  diffieHellman,
  generateKeyPairSync,
  hkdfSync,
} from 'node:crypto'

import { PacketCipher } from '../cipher/index.ts'
import type { KeyPair } from '../keys/index.ts'

/**
 * One end's X25519 keys, turned into a cipher for each session
 * @class
 */
export class KeyExchange {
  /**
   * DER header in front of a raw X25519 public key
   */
  private static readonly header: Buffer = Buffer.from(
    '302a300506032b656e032100',
    'hex',
  )

  /**
   * Bytes in a raw key
   */
  private static readonly keySize: number = 32

  /**
   * Public key the other end needs
   */
  public readonly publicKey: Uint8Array

  /**
   * Imported private key
   */
  private readonly privateKey: KeyObject

  /**
   * @param pair raw keys for this end
   */
  public constructor(pair: KeyPair) {
    this.publicKey = pair.publicKey
    this.privateKey = KeyExchange.importPrivate(pair)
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
   * Agrees on session keys with the other end
   * @param theirs their 32 byte public key
   * @param salt binds the keys to this session
   * @param client whether this is the client end
   */
  public derive(
    theirs: Uint8Array,
    salt: Uint8Array,
    client: boolean,
  ): PacketCipher {
    let shared: Buffer
    try {
      shared = diffieHellman({
        privateKey: this.privateKey,
        publicKey: KeyExchange.importPublic(theirs),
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
  private static importPublic(raw: Uint8Array): KeyObject {
    if (raw.length !== KeyExchange.keySize) {
      throw new RangeError('Key length is invalid')
    }

    return createPublicKey({
      /**
       * X25519 SPKI DER bytes
       */
      key: Buffer.concat([KeyExchange.header, raw]),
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
  private static importPrivate(pair: KeyPair): KeyObject {
    try {
      return createPrivateKey({
        /**
         * Raw keys in JWK form
         */
        key: {
          kty: 'OKP',
          crv: 'X25519',
          x: Buffer.from(pair.publicKey).toString('base64url'),
          d: Buffer.from(pair.privateKey).toString('base64url'),
        },
        /**
         * JSON Web Key
         */
        format: 'jwk',
      })
    } catch (cause) {
      throw new Error('Key pair is invalid', { cause })
    }
  }
}
