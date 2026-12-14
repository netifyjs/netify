import type { DuplexHandler } from '../../handler/contracts/duplex/index.ts'
import { DuplexHandlerAdapter } from '../../handler/duplex/index.ts'
import type { InboundEvent } from '../../handler/events/inbound/index.ts'
import type { OutboundEvent } from '../../handler/events/outbound/index.ts'
import { InboundHandlerAdapter } from '../../handler/inbound/index.ts'
import { OutboundHandlerAdapter } from '../../handler/outbound/index.ts'
import { HeadHandler } from '../../pipeline/head/handler/index.ts'
import { TailHandler } from '../../pipeline/tail/index.ts'

/**
 * Pipeline event name a handler can implement
 */
type HandlerEvent = InboundEvent | OutboundEvent

/**
 * Works out and caches the event bitmask for each handler
 * @class
 */
export class HandlerMask {
  /**
   * One bit per event a handler can override
   */
  public static readonly bits: Readonly<
    Record<InboundEvent | OutboundEvent, number>
  > = {
    channelActive: 1,
    channelInactive: 2,
    channelRead: 4,
    channelReadComplete: 8,
    channelWritabilityChanged: 16,
    userEventTriggered: 32,
    exceptionCaught: 64,
    write: 128,
    flush: 256,
    close: 512,
  }

  /**
   * Event names checked on each handler
   */
  private static readonly eventNames: readonly HandlerEvent[] = [
    'channelActive',
    'channelInactive',
    'channelRead',
    'channelReadComplete',
    'channelWritabilityChanged',
    'userEventTriggered',
    'exceptionCaught',
    'write',
    'flush',
    'close',
  ]

  /**
   * Event bit values lined up with eventNames
   */
  private static readonly eventBits: readonly number[] = [
    HandlerMask.bits.channelActive,
    HandlerMask.bits.channelInactive,
    HandlerMask.bits.channelRead,
    HandlerMask.bits.channelReadComplete,
    HandlerMask.bits.channelWritabilityChanged,
    HandlerMask.bits.userEventTriggered,
    HandlerMask.bits.exceptionCaught,
    HandlerMask.bits.write,
    HandlerMask.bits.flush,
    HandlerMask.bits.close,
  ]

  /**
   * Shared mask resolver
   */
  public static readonly shared: HandlerMask = new HandlerMask()

  /**
   * Fixed event mask for HeadHandler
   */
  private static readonly headMask: number =
    HandlerMask.bits.write | HandlerMask.bits.flush | HandlerMask.bits.close

  /**
   * Fixed event mask for TailHandler
   */
  private static readonly tailMask: number =
    HandlerMask.bits.channelRead | HandlerMask.bits.exceptionCaught

  /**
   * Adapter methods that only pass events on
   */
  private readonly defaults: ReadonlySet<unknown>

  /**
   * Masks already worked out, by prototype
   */
  private readonly masks: WeakMap<object, number>

  /**
   * Collects the default adapter methods
   */
  private constructor() {
    this.defaults = HandlerMask.collectDefaults()
    this.masks = new WeakMap<object, number>()
  }

  /**
   * Events a handler overrides, cached per class
   * @param handler the handler
   */
  public of(handler: DuplexHandler): number {
    if (handler.constructor === HeadHandler) return HandlerMask.headMask
    if (handler.constructor === TailHandler) return HandlerMask.tailMask

    const prototype: unknown = Object.getPrototypeOf(handler)
    const shared =
      typeof prototype === 'object' &&
      prototype !== null &&
      prototype !== Object.prototype &&
      !this.hasOwnCallbacks(handler)

    if (shared) {
      const cached = this.masks.get(prototype)
      if (cached !== undefined) return cached
    }

    const mask = this.computeMask(handler)
    if (shared) this.masks.set(prototype, mask)
    return mask
  }

  /**
   * Adapter methods that only pass events on
   */
  private static collectDefaults(): ReadonlySet<unknown> {
    const prototypes: readonly Partial<Record<HandlerEvent, unknown>>[] = [
      InboundHandlerAdapter.prototype,
      OutboundHandlerAdapter.prototype,
      DuplexHandlerAdapter.prototype,
    ]
    const defaults = new Set<unknown>()

    for (const prototype of prototypes) {
      for (const event of HandlerMask.eventNames) {
        const method = prototype[event]
        if (method !== undefined) defaults.add(method)
      }
    }

    return defaults
  }

  /**
   * Whether callbacks were set on the instance itself
   * @param handler the handler
   */
  private hasOwnCallbacks(handler: DuplexHandler): boolean {
    for (const event of HandlerMask.eventNames) {
      if (Object.hasOwn(handler, event)) return true
    }

    return false
  }

  /**
   * Works out the mask from the handler's methods
   * @param handler the handler
   */
  private computeMask(handler: DuplexHandler): number {
    const record: Partial<Record<HandlerEvent, unknown>> = handler
    const names = HandlerMask.eventNames
    const bits = HandlerMask.eventBits
    let mask = 0

    for (let index = 0; index < names.length; index++) {
      const event = names[index]
      const bit = bits[index]
      if (event === undefined || bit === undefined) continue

      const method = record[event]
      if (typeof method === 'function' && !this.defaults.has(method)) {
        mask |= bit
      }
    }

    return mask
  }
}
