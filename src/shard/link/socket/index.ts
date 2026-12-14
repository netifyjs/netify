import {
  chmodSync,
  linkSync,
  lstatSync,
  mkdirSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
} from 'node:fs'
import { isIPv4 } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import type { ServerChannel } from '../../../bootstrap/listener/index.ts'
import { ServerBootstrap } from '../../../bootstrap/server/index.ts'
import type { Channel } from '../../../channel/index.ts'
import { Cluster } from '../../../cluster/index.ts'
import type { ShardPeer } from '../../member/index.ts'

/**
 * A newer link's socket file and the spare name that keeps it
 */
type KeptSocket = {
  /**
   * Where shards dial
   */
  readonly path: string

  /**
   * A second name for the same socket
   */
  readonly spare: string
}

/**
 * Binds and tears down a shard's incoming listener and Unix socket files
 * @class
 */
export class LinkServer {
  /**
   * Where this shard listens, or null for a lone shard
   */
  private readonly own: ShardPeer | null

  /**
   * Owner-only directory holding default local cluster sockets, or null
   */
  private readonly localDirectory: string | null

  /**
   * Names this process, new on every start
   */
  private readonly instance: string

  /**
   * Where other shards connect, null for a lone shard
   */
  private server: ServerChannel | null

  /**
   * Identity of the Unix socket file this link bound, or null
   */
  private socket: string | null

  /**
   * @param own listener address, or null for a lone shard
   * @param localDirectory default cluster socket directory, or null
   * @param instance unique process identifier
   */
  public constructor(
    own: ShardPeer | null,
    localDirectory: string | null,
    instance: string,
  ) {
    this.own = own
    this.localDirectory = localDirectory
    this.instance = instance
    this.server = null
    this.socket = null
  }

  /**
   * Owner-only directory path for one local cluster's sockets
   * @param cluster the cluster id
   */
  public static localDirectoryFor(cluster: string): string {
    return join(tmpdir(), `netify-${cluster}`)
  }

  /**
   * Unix socket paths for every worker in this cluster, empty outside one
   */
  public static localPeers(): ShardPeer[] {
    const cluster = Cluster.clusterId
    const count = Cluster.workerCount
    if (cluster === null || count === null) return []

    const directory = LinkServer.localDirectoryFor(cluster)
    return Array.from(
      { length: count },
      (_: unknown, index: number): ShardPeer => ({
        unix: join(directory, `${String(index)}.sock`),
      }),
    )
  }

  /**
   * Whether a host stays on the local loopback interface
   * @param host host name or IP literal
   */
  public static isLoopback(host: string): boolean {
    let plain = host.trim().toLowerCase()
    if (plain.startsWith('[') && plain.endsWith(']')) {
      plain = plain.slice(1, -1)
    }

    if (
      plain === 'localhost' ||
      plain === '::1' ||
      plain === '0:0:0:0:0:0:0:1'
    ) {
      return true
    }

    if (isIPv4(plain) && plain.startsWith('127.')) return true

    if (plain.startsWith('::ffff:')) {
      const mapped = plain.slice(7)
      return isIPv4(mapped) && mapped.startsWith('127.')
    }

    return false
  }

  /**
   * Binds this shard's address, nothing for a lone shard
   * @param maxShards maximum shard count used to scale connection caps
   * @param onChannel configures each accepted peer channel
   */
  public async listen(
    maxShards: number,
    onChannel: (channel: Channel) => void,
  ): Promise<void> {
    const own = this.own
    if (own === null) return

    if ('unix' in own && this.localDirectory !== null) {
      mkdirSync(this.localDirectory, {
        /**
         * Safe across sibling workers starting together
         */
        recursive: true,
        /**
         * Restricts access to the cluster owner
         */
        mode: 0o700,
      })
      const stat = lstatSync(this.localDirectory)
      if (!stat.isDirectory() || stat.isSymbolicLink()) {
        throw new Error('Socket directory is invalid')
      }

      if (
        typeof process.getuid === 'function' &&
        stat.uid !== process.getuid()
      ) {
        throw new Error('Socket directory is owned by another user')
      }

      chmodSync(this.localDirectory, 0o700)
    }

    this.removeSocket()
    const bootstrap = new ServerBootstrap()
    if (!('unix' in own)) {
      bootstrap.options({
        /**
         * Caps open connections on the shard listener
         */
        maxConnections: maxShards * 4,
        /**
         * Caps open connections from one remote host
         */
        maxConnectionsPerAddress: maxShards * 2,
      })
    }

    this.server = await bootstrap.childHandler(onChannel).bind(own)
    if ('unix' in own) chmodSync(own.unix, 0o600)
    this.socket = this.socketIdentity()
  }

  /**
   * Closes the listener and cleans up or preserves the Unix socket file
   */
  public async close(): Promise<void> {
    const kept = this.keepSocket()
    await this.server?.close()

    if (kept === null) {
      this.removeSocket()
      this.removeDirectory()
    } else {
      renameSync(kept.spare, kept.path)
    }
  }

  /**
   * Holds on to a socket file that a newer link bound at this shard's path, or null
   */
  private keepSocket(): KeptSocket | null {
    const own = this.own
    const current = this.socketIdentity()
    if (own === null || !('unix' in own)) return null
    if (current === null || current === this.socket) return null

    const spare = `${own.unix}.${this.instance}`
    linkSync(own.unix, spare)

    return { path: own.unix, spare }
  }

  /**
   * What tells this shard's Unix socket file from a later one, or null
   */
  private socketIdentity(): string | null {
    const own = this.own
    if (own === null || !('unix' in own)) return null

    const stats = statSync(own.unix, {
      /**
       * A missing file is an answer too
       */
      throwIfNoEntry: false,
    })

    return stats === undefined
      ? null
      : `${String(stats.ino)}:${String(stats.birthtimeMs)}`
  }

  /**
   * Deletes a stale Unix socket file
   */
  private removeSocket(): void {
    const own = this.own
    if (own !== null && 'unix' in own) rmSync(own.unix, { force: true })
  }

  /**
   * Removes the local cluster socket directory once no sockets remain inside
   */
  private removeDirectory(): void {
    if (this.localDirectory === null) return

    try {
      rmdirSync(this.localDirectory)
    } catch {
      return
    }
  }
}
