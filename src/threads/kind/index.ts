/**
 * What each record between the main thread and a connection thread means
 */
export const ThreadKind = {
  /**
   * Text message
   */
  text: 1,
  /**
   * Binary message
   */
  binary: 2,
  /**
   * Ping frame
   */
  ping: 3,
  /**
   * Pong frame
   */
  pong: 4,
  /**
   * Closes a socket, or says it closed
   */
  close: 5,
  /**
   * Cuts a socket off
   */
  terminate: 6,
  /**
   * Joins a topic
   */
  subscribe: 7,
  /**
   * Leaves a topic
   */
  unsubscribe: 8,
  /**
   * Text for a topic
   */
  publishText: 9,
  /**
   * Bytes for a topic
   */
  publishBinary: 10,
  /**
   * Stops reading from a socket
   */
  pause: 11,
  /**
   * Reads from a socket again
   */
  resume: 12,
  /**
   * Request waiting to be let in
   */
  request: 13,
  /**
   * Lets a request in
   */
  accept: 14,
  /**
   * Turns a request away
   */
  reject: 15,
  /**
   * Socket that finished its upgrade
   */
  open: 16,
  /**
   * Socket that backed up
   */
  busy: 17,
  /**
   * Socket that caught up
   */
  ready: 18,
  /**
   * Socket whose queue overflowed
   */
  overflow: 19,
  /**
   * Stops accepting, or says it has
   */
  stop: 20,
  /**
   * Closes a socket once everything is out
   */
  end: 21,
  /**
   * Something went wrong on a socket
   */
  error: 22,
  /**
   * A socket was silent for too long
   */
  timeout: 23,
  /**
   * A TLS handshake finished
   */
  handshake: 24,
  /**
   * Turns small write batching off
   */
  noDelay: 25,
  /**
   * Turns TCP keep-alive on
   */
  keepAlive: 26,
  /**
   * Seconds of silence a socket gets
   */
  idle: 27,
  /**
   * Somebody connected and is starting TLS
   */
  raw: 28,
  /**
   * Asks how busy the thread is, or the answer
   */
  load: 29,
  /**
   * Cuts a raw connection off
   */
  cut: 30,
  /**
   * A raw connection left before its handshake
   */
  freed: 31,
  /**
   * A raw connection is over
   */
  gone: 32,
  /**
   * Gives an address a number
   */
  address: 33,
  /**
   * Packet from or for one peer
   */
  datagram: 34,
  /**
   * Packet for several peers
   */
  spread: 35,
  /**
   * Packets that never went out
   */
  lost: 36,
  /**
   * Asks whether everything so far is out, or says that it is
   */
  check: 37,
  /**
   * Asks the thread to finish its last answers, or says that they're out
   */
  leave: 38,
  /**
   * A raw connection's socket opened
   */
  taken: 39,
} as const
