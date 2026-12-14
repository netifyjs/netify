import type { RuntimeUdpSocket } from '../../../runtime/types/index.ts'

/**
 * Runtime UDP socket tagged with whether it's tied to one peer
 */
export type UdpHandle =
  | {
      /**
       * Free to send anywhere, each write needs a recipient
       */
      readonly kind: 'bound'
      /**
       * Unconnected runtime UDP socket
       */
      readonly socket: RuntimeUdpSocket
    }
  | {
      /**
       * Locked to one peer, recipients are ignored
       */
      readonly kind: 'connected'
      /**
       * Connected runtime UDP socket
       */
      readonly socket: RuntimeUdpSocket
    }
