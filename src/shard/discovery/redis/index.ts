import { ConsoleLogger, type Logger } from '../../../logger/index.ts'
import type {
  RuntimeRedisClient,
  RuntimeTimeout,
} from '../../../runtime/types/index.ts'
import { DiscoveryAdapter } from '../adapter/index.ts'
import type { Discovery, ShardMember, ShardSelf } from '../../member/index.ts'

/**
 * Settings for RedisDiscovery
 */
export type RedisDiscoveryOptions = {
  /**
   * Connection the commands run on
   */
  readonly redis: RuntimeRedisClient

  /**
   * Names the cluster, so several can share one Redis
   */
  readonly cluster: string

  /**
   * Milliseconds a shard keeps its place without renewing it, 10000 by default
   */
  readonly lease?: number

  /**
   * Hears about renewals that failed, the console by default
   */
  readonly logger?: Logger
}

/**
 * Lets shards claim ids in Redis and keep them alive with a lease
 * @class
 */
export class RedisDiscovery implements Discovery {
  /**
   * Claims the first free id in range, or -1
   */
  private static readonly claimScript: string = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local lease = tonumber(ARGV[3])
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)
for i = 1, #expired do
  redis.call('HDEL', KEYS[2], expired[i])
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
for id = tonumber(ARGV[4]), tonumber(ARGV[5]) do
  local field = tostring(id)
  local current = redis.call('HGET', KEYS[2], field)
  local score = redis.call('ZSCORE', KEYS[1], field)
  if not current or not score or tonumber(score) <= now then
    redis.call('ZREM', KEYS[1], field)
    local value = cjson.encode({ id = id, address = cjson.decode(ARGV[1]), instance = ARGV[2] })
    redis.call('HSET', KEYS[2], field, value)
    redis.call('ZADD', KEYS[1], now + lease, field)
    return id
  end
end
return -1`

  /**
   * Extends this shard's lease, 0 if another process holds the id now
   */
  private static readonly renewScript: string = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local value = redis.call('HGET', KEYS[2], ARGV[1])
if not value or cjson.decode(value).instance ~= ARGV[2] then return 0 end
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score or tonumber(score) <= now then
  redis.call('ZREM', KEYS[1], ARGV[1])
  redis.call('HDEL', KEYS[2], ARGV[1])
  return 0
end
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[3]), ARGV[1])
return 1`

  /**
   * Every shard whose lease hasn't run out
   */
  private static readonly membersScript: string = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now)
for i = 1, #expired do
  redis.call('HDEL', KEYS[2], expired[i])
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local ids = redis.call('ZRANGE', KEYS[1], 0, -1)
local result = {}
for i = 1, #ids do
  local value = redis.call('HGET', KEYS[2], ids[i])
  if value then
    result[#result + 1] = value
  else
    redis.call('ZREM', KEYS[1], ids[i])
  end
end
return result`

  /**
   * Gives the id back if this process still holds it
   */
  private static readonly leaveScript: string = `
local value = redis.call('HGET', KEYS[2], ARGV[1])
if value and cjson.decode(value).instance == ARGV[2] then
  redis.call('HDEL', KEYS[2], ARGV[1])
  redis.call('ZREM', KEYS[1], ARGV[1])
end
return 1`

  /**
   * Milliseconds a shard keeps its place without renewing it
   */
  public readonly lease: number

  /**
   * None, shards stop before their lease runs out
   */
  public readonly grace: number

  /**
   * Connection the commands run on
   */
  private readonly redis: RuntimeRedisClient

  /**
   * Who holds a lease, by expiry
   */
  private readonly index: string

  /**
   * Per-id lease entries sharing the cluster hash slot
   */
  private readonly leases: string

  /**
   * Hears about renewals that failed
   */
  private readonly logger: Logger

  /**
   * This process, or null before it joins
   */
  private instance: string | null

  /**
   * Claimed shard id field in the leases hash, or null before it joins
   */
  private shardField: string | null

  /**
   * Safe deadline from the last good renewal
   */
  private until: number

  /**
   * Renews the lease, or null
   */
  private timer: RuntimeTimeout | null

  /**
   * Set once the id was lost or given up
   */
  private ended: boolean

  /**
   * @param options connection, cluster name and lease
   */
  public constructor(options: RedisDiscoveryOptions) {
    const lease = options.lease ?? 10000
    if (!Number.isInteger(lease) || lease < 300) {
      throw new RangeError('Lease is invalid')
    }

    if (
      options.cluster === '' ||
      options.cluster.includes('{') ||
      options.cluster.includes('}')
    ) {
      throw new RangeError('Cluster name is invalid')
    }

    this.lease = lease
    this.grace = 0
    this.redis = options.redis
    this.index = `netify:{${options.cluster}}:members`
    this.leases = `netify:{${options.cluster}}:leases`
    this.logger = options.logger ?? new ConsoleLogger()
    this.instance = null
    this.shardField = null
    this.until = 0
    this.timer = null
    this.ended = false
  }

  /**
   * Claims the id asked for, or the lowest free one
   * @param self id, address and process
   */
  public async join(self: ShardSelf): Promise<number> {
    const first = self.id ?? 0
    const last = self.id ?? self.limit - 1
    if (!Number.isInteger(first) || first < 0 || last >= self.limit) {
      throw new RangeError('Shard is invalid')
    }

    const started = performance.now()
    const claimed: unknown = await this.redis.send('EVAL', [
      RedisDiscovery.claimScript,
      '2',
      this.index,
      this.leases,
      JSON.stringify(self.address),
      self.instance,
      String(this.lease),
      String(first),
      String(last),
    ])
    if (typeof claimed !== 'number') throw new Error('Reply is invalid')
    if (claimed < 0) {
      throw new Error(self.id === null ? 'Cluster is full' : 'Shard is taken')
    }

    this.instance = self.instance
    this.shardField = String(claimed)
    this.until = started + (this.lease * 2) / 3
    this.schedule()
    return claimed
  }

  /**
   * Every shard holding a lease right now
   */
  public async members(): Promise<readonly ShardMember[]> {
    const values: unknown = await this.redis.send('EVAL', [
      RedisDiscovery.membersScript,
      '2',
      this.index,
      this.leases,
    ])
    if (!Array.isArray(values)) throw new Error('Reply is invalid')

    return values.map((value: unknown): ShardMember => {
      const member = RedisDiscovery.memberOf(value)
      if (member === null) throw new Error('Shard list is invalid')

      return member
    })
  }

  /**
   * Two thirds of a lease after the last renewal began, 0 once the id is lost
   */
  public safeUntil(): number {
    return this.until
  }

  /**
   * Stops renewing and gives the id back
   */
  public async leave(): Promise<void> {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
    this.ended = true
    this.until = 0
    if (this.shardField === null || this.instance === null) return

    await this.redis.send('EVAL', [
      RedisDiscovery.leaveScript,
      '2',
      this.index,
      this.leases,
      this.shardField,
      this.instance,
    ])
  }

  /**
   * Plans the next renewal
   */
  private schedule(): void {
    if (this.ended) return

    this.timer = setTimeout((): void => {
      this.timer = null
      void this.renew()
    }, this.lease / 3)
    this.timer.unref()
  }

  /**
   * Extends the lease, moving the safe deadline on success
   */
  private async renew(): Promise<void> {
    const field = this.shardField
    const instance = this.instance
    if (field === null || instance === null) return

    const started = performance.now()
    try {
      const renewed: unknown = await this.redis.send('EVAL', [
        RedisDiscovery.renewScript,
        '2',
        this.index,
        this.leases,
        field,
        instance,
        String(this.lease),
      ])
      if (this.ended) return

      if (renewed === 1) this.until = started + (this.lease * 2) / 3
      else this.lost()
    } catch (err) {
      if (this.ended) return
      this.logger.warn({ err }, 'Lease renewal failed')
    }

    this.schedule()
  }

  /**
   * Gives up for good once another process took the id
   */
  private lost(): void {
    this.logger.warn({ shard: this.shardField }, 'Shard id was taken')
    this.ended = true
    this.until = 0
  }

  /**
   * A member from one stored value, or null
   * @param value what Redis returned
   */
  private static memberOf(value: unknown): ShardMember | null {
    if (typeof value !== 'string') return null

    let parsed: unknown
    try {
      parsed = JSON.parse(value)
    } catch {
      return null
    }

    if (typeof parsed !== 'object' || parsed === null) return null
    if (!('id' in parsed && 'address' in parsed && 'instance' in parsed)) {
      return null
    }

    const { id, instance } = parsed
    const address = DiscoveryAdapter.addressOf(parsed.address)
    if (typeof id !== 'number' || !Number.isInteger(id) || id < 0) return null
    if (typeof instance !== 'string' || address === null) return null

    return { id, address, instance }
  }
}
