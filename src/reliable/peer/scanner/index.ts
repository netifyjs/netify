import { ByteBuf } from '../../../buffer/index.ts'
import type { Deliver, Lane } from '../../lane/index.ts'
import { ReliableMessage } from '../../message/index.ts'
import { fragmentFlag } from '../../packet/index.ts'
import type { ReceiptKind } from '../kind/index.ts'
import type { ReliablePeer } from '../peer/index.ts'
import { Receipt } from '../receipt/index.ts'

/**
 * Inbound packet message header validator and lane dispatcher
 * @class
 */
export class PacketScanner {
  /**
   * Number of integers recorded per scanned message inside a data packet
   */
  private static readonly scanStride: number = 6

  /**
   * Reusable flat storage for parsed message descriptors during receive
   */
  private static scanRecords: Int32Array = new Int32Array(
    64 * PacketScanner.scanStride,
  )

  /**
   * Peer that owns delivered messages
   */
  private readonly owner: ReliablePeer

  /**
   * Peer lanes by index
   */
  private readonly lanes: readonly Lane[]

  /**
   * Biggest message after joining fragments
   */
  private readonly maxMessageSize: number

  /**
   * Most fragments one message can be cut into
   */
  private readonly maxFragments: number

  /**
   * Messages from the packet being read
   */
  private reading: ReliableMessage[]

  /**
   * Lane of the message being read
   */
  private readingLane: number

  /**
   * Hands lane output to the reading list
   */
  private readonly deliver: Deliver

  /**
   * Fresh packet scanner for one peer
   * @param owner peer that receives decoded messages
   * @param lanes peer lanes by index
   * @param maxMessageSize biggest assembled message in bytes
   * @param maxFragments maximum fragments allowed per message
   */
  public constructor(
    owner: ReliablePeer,
    lanes: readonly Lane[],
    maxMessageSize: number,
    maxFragments: number,
  ) {
    this.owner = owner
    this.lanes = lanes
    this.maxMessageSize = maxMessageSize
    this.maxFragments = maxFragments
    this.reading = []
    this.readingLane = 0
    this.deliver = (
      content: Uint8Array,
      offset: number,
      length: number,
    ): void => {
      const buffer =
        offset === 0 && length === content.length
          ? ByteBuf.wrap(content)
          : new ByteBuf(
              content,
              length,
              ByteBuf.defaultMaxCapacity,
              offset,
              offset + length,
            )
      this.reading.push(
        new ReliableMessage(this.owner, this.readingLane, buffer),
      )
    }
  }

  /**
   * Checks every message header and records offsets before mutating state
   * @param bytes the packet or its opened body
   * @param start where the first message begins
   */
  public scan(bytes: Uint8Array, start: number): number {
    const end = bytes.length
    let offset = start
    let messages = 0

    while (offset < end) {
      const head = bytes[offset] ?? 0
      const laneIndex = head & 0x7f
      const lane = this.lanes[laneIndex]
      if (lane === undefined || offset + 4 > end) return -1

      const id = ((bytes[offset + 1] ?? 0) << 8) | (bytes[offset + 2] ?? 0)
      offset += 3
      let index = 0
      let count = 1
      if ((head & fragmentFlag) !== 0) {
        if (offset + 2 > end) return -1

        index = bytes[offset] ?? 0
        count = bytes[offset + 1] ?? 0
        offset += 2
        if (!lane.reliable || count < 2 || index >= count) return -1
        if (count > this.maxFragments) return -1
      }

      let length = 0
      let shift = 0
      let byte = 0x80
      while ((byte & 0x80) !== 0) {
        if (offset >= end || shift > 14) return -1
        byte = bytes[offset] ?? 0
        offset += 1
        length |= (byte & 0x7f) << shift
        shift += 7
      }

      if (offset + length > end || length > this.maxMessageSize) {
        return -1
      }

      const slot = messages * PacketScanner.scanStride
      if (slot + PacketScanner.scanStride > PacketScanner.scanRecords.length) {
        const grown = new Int32Array(PacketScanner.scanRecords.length * 2)
        grown.set(PacketScanner.scanRecords)
        PacketScanner.scanRecords = grown
      }

      const records = PacketScanner.scanRecords
      records[slot] = laneIndex
      records[slot + 1] = id
      records[slot + 2] = index
      records[slot + 3] = count
      records[slot + 4] = offset
      records[slot + 5] = length
      messages += 1
      offset += length
    }

    return messages
  }

  /**
   * Hands scanned messages to their lanes without re-parsing headers
   * @param bytes the packet or its opened body
   * @param messageCount validated messages recorded in scanRecords
   * @param out receives every decoded message
   */
  public read(
    bytes: Uint8Array,
    messageCount: number,
    out: ReliableMessage[],
  ): ReceiptKind {
    let receipt: ReceiptKind = Receipt.taken
    const records = PacketScanner.scanRecords
    this.reading = out

    for (let item = 0; item < messageCount; item++) {
      const slot = item * PacketScanner.scanStride
      const laneIndex = records[slot] ?? 0
      const lane = this.lanes[laneIndex]
      if (lane === undefined) return Receipt.malformed

      const offset = records[slot + 4] ?? 0
      const length = records[slot + 5] ?? 0
      this.readingLane = laneIndex
      const taken = lane.receive(
        records[slot + 1] ?? 0,
        records[slot + 2] ?? 0,
        records[slot + 3] ?? 1,
        bytes,
        this.deliver,
        offset,
        length,
      )
      if (!taken) receipt = Receipt.refused
    }

    return receipt
  }
}
