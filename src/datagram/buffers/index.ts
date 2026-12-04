import { FFIType, dlopen, ptr } from 'bun:ffi'

/**
 * Which of a socket's two kernel buffers
 */
export type SocketBufferKind = 'receive' | 'send'

/**
 * How one operating system spells its socket buffer options
 */
type BufferPlatform = {
  /**
   * Libraries that may hold the calls, tried in order
   */
  readonly libraries: readonly string[]

  /**
   * Level the options live at
   */
  readonly level: number

  /**
   * Option number of the receive buffer
   */
  readonly receive: number

  /**
   * Option number of the send buffer
   */
  readonly send: number

  /**
   * How many times the real size the system reports
   */
  readonly scale: number

  /**
   * Whether a socket is passed as 64 bits
   */
  readonly wide: boolean
}

/**
 * The calls as Linux and macOS declare them
 */
const narrowCalls = {
  setsockopt: {
    args: [FFIType.i32, FFIType.i32, FFIType.i32, FFIType.ptr, FFIType.u32],
    returns: FFIType.i32,
  },
  getsockopt: {
    args: [FFIType.i32, FFIType.i32, FFIType.i32, FFIType.ptr, FFIType.ptr],
    returns: FFIType.i32,
  },
} as const

/**
 * The calls as Windows declares them
 */
const wideCalls = {
  setsockopt: {
    args: [FFIType.u64, FFIType.i32, FFIType.i32, FFIType.ptr, FFIType.i32],
    returns: FFIType.i32,
  },
  getsockopt: {
    args: [FFIType.u64, FFIType.i32, FFIType.i32, FFIType.ptr, FFIType.ptr],
    returns: FFIType.i32,
  },
} as const

/**
 * A loaded library with the narrow calls
 */
type NarrowLibrary = ReturnType<typeof dlopen<typeof narrowCalls>>

/**
 * A loaded library with the wide calls
 */
type WideLibrary = ReturnType<typeof dlopen<typeof wideCalls>>

/**
 * Sizes the kernel buffers of a socket Bun opened
 * @class
 */
export class SocketBuffers {
  /**
   * Option spellings by process.platform
   */
  private static readonly platforms: Readonly<Record<string, BufferPlatform>> =
    {
      linux: {
        libraries: [
          'libc.so.6',
          'libc.musl-x86_64.so.1',
          'libc.musl-aarch64.so.1',
        ],
        level: 1,
        receive: 8,
        send: 7,
        scale: 2,
        wide: false,
      },
      darwin: {
        libraries: ['libSystem.B.dylib'],
        level: 0xffff,
        receive: 0x1002,
        send: 0x1001,
        scale: 1,
        wide: false,
      },
      win32: {
        libraries: ['ws2_32.dll'],
        level: 0xffff,
        receive: 0x1002,
        send: 0x1001,
        scale: 1,
        wide: true,
      },
    }

  /**
   * The library once it's loaded on Linux or macOS, or null
   */
  private static narrow: NarrowLibrary | null = null

  /**
   * The library once it's loaded on Windows, or null
   */
  private static wide: WideLibrary | null = null

  /**
   * The socket's file descriptor
   */
  private readonly descriptor: number

  /**
   * @param descriptor the socket's file descriptor
   */
  private constructor(descriptor: number) {
    this.descriptor = descriptor
  }

  /**
   * The buffers of one socket
   * @param descriptor the socket's file descriptor
   */
  public static of(descriptor: number): SocketBuffers {
    return new SocketBuffers(descriptor)
  }

  /**
   * Asks for a buffer size and gives back the bytes the system granted
   * @param kind which buffer
   * @param size bytes to ask for
   */
  public resize(kind: SocketBufferKind, size: number): number {
    const descriptor = this.descriptor
    const platform = SocketBuffers.platform()
    const option = kind === 'receive' ? platform.receive : platform.send
    const value = Int32Array.of(size)
    const length = Int32Array.of(value.byteLength)

    const failed = platform.wide
      ? SocketBuffers.resizeWide(descriptor, platform, option, value, length)
      : SocketBuffers.resizeNarrow(descriptor, platform, option, value, length)
    if (failed) throw new Error('Socket buffer was not set')

    return Math.floor((value[0] ?? 0) / platform.scale)
  }

  /**
   * Sets and reads back through the narrow calls, true if either failed
   * @param descriptor the socket's file descriptor
   * @param platform how this system spells the options
   * @param option which buffer's option number
   * @param value the size going in and the granted size coming out
   * @param length byte length of the value
   */
  private static resizeNarrow(
    descriptor: number,
    platform: BufferPlatform,
    option: number,
    value: Int32Array,
    length: Int32Array,
  ): boolean {
    const calls = SocketBuffers.loadNarrow(platform).symbols
    const level = platform.level

    return (
      calls.setsockopt(
        descriptor,
        level,
        option,
        ptr(value),
        value.byteLength,
      ) !== 0 ||
      calls.getsockopt(descriptor, level, option, ptr(value), ptr(length)) !== 0
    )
  }

  /**
   * Sets and reads back through the wide calls, true if either failed
   * @param descriptor the socket's handle
   * @param platform how this system spells the options
   * @param option which buffer's option number
   * @param value the size going in and the granted size coming out
   * @param length byte length of the value
   */
  private static resizeWide(
    descriptor: number,
    platform: BufferPlatform,
    option: number,
    value: Int32Array,
    length: Int32Array,
  ): boolean {
    const calls = SocketBuffers.loadWide(platform).symbols
    const socket = BigInt(descriptor)
    const level = platform.level

    return (
      calls.setsockopt(socket, level, option, ptr(value), value.byteLength) !==
        0 ||
      calls.getsockopt(socket, level, option, ptr(value), ptr(length)) !== 0
    )
  }

  /**
   * Option spellings for the system this process runs on
   */
  private static platform(): BufferPlatform {
    const platform = SocketBuffers.platforms[process.platform]
    if (platform === undefined) {
      throw new Error('Socket buffers are not supported here')
    }

    return platform
  }

  /**
   * Loads the narrow calls once
   * @param platform where to look for them
   */
  private static loadNarrow(platform: BufferPlatform): NarrowLibrary {
    if (SocketBuffers.narrow !== null) return SocketBuffers.narrow

    let failure: unknown = null
    for (const library of platform.libraries) {
      try {
        SocketBuffers.narrow = dlopen<typeof narrowCalls>(library, narrowCalls)
        return SocketBuffers.narrow
      } catch (cause) {
        failure = cause
      }
    }

    throw new Error('Socket library is missing', { cause: failure })
  }

  /**
   * Loads the wide calls once
   * @param platform where to look for them
   */
  private static loadWide(platform: BufferPlatform): WideLibrary {
    if (SocketBuffers.wide !== null) return SocketBuffers.wide

    let failure: unknown = null
    for (const library of platform.libraries) {
      try {
        SocketBuffers.wide = dlopen<typeof wideCalls>(library, wideCalls)
        return SocketBuffers.wide
      } catch (cause) {
        failure = cause
      }
    }

    throw new Error('Socket library is missing', { cause: failure })
  }
}
