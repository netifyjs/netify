import type { Receipt } from '../receipt/index.ts'

/**
 * One of the Receipt values
 */
export type ReceiptKind = (typeof Receipt)[keyof typeof Receipt]
