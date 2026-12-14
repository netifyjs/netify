/**
 * How a group or gateway handles an unwritable channel
 */
export type SlowConsumerPolicy = 'queue' | 'drop' | 'close'
