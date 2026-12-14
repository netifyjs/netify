/**
 * How messages on a lane get delivered
 */
export type Delivery =
  | 'reliable-ordered'
  | 'reliable-unordered'
  | 'unreliable-sequenced'
  | 'unreliable'
