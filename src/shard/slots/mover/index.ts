/**
 * Moves everything in one slot between shards, written by whatever owns the state
 */
export type SlotMover = {
  /**
   * Freezes a slot and packs everything in it, null to try again later or a throw to keep it
   * @param slot the slot
   */
  pack(slot: number): Uint8Array | null

  /**
   * Takes over a slot in one go, throwing to refuse it
   * @param slot the slot
   * @param bytes what pack gave on the other shard
   * @param from the shard that sent it
   */
  unpack(slot: number, bytes: Uint8Array, from: number): void

  /**
   * Lets go of a frozen slot the new shard took
   * @param slot the slot
   * @param to the shard that has it now
   */
  release(slot: number, to: number): void

  /**
   * Thaws a frozen slot the new shard turned down
   * @param slot the slot
   */
  restore(slot: number): void

  /**
   * Throws away everything in a slot this shard can't keep
   * @param slot the slot
   */
  drop(slot: number): void

  /**
   * How busy a slot is, like its player count
   * @param slot the slot
   */
  weight(slot: number): number
}
