import { createRequire } from 'node:module'

import type { RuntimeUdpBufferKind } from '../../types/index.ts'

/**
 * Operating system spelling for socket buffer options
 */
type BufferPlatform = {
  /**
   * Shared libraries searched in order
   */
  readonly libraries: readonly string[]

  /**
   * Socket option level
   */
  readonly level: number

  /**
   * Receive buffer option identifier
   */
  readonly receive: number

  /**
   * Send buffer option identifier
   */
  readonly send: number

  /**
   * Kernel reporting multiplier
   */
  readonly scale: number

  /**
   * Whether socket handles are 64-bit
   */
  readonly wide: boolean
}

/**
 * Narrow setsockopt and getsockopt symbol pair
 */
type NarrowSymbols = {
  /**
   * Applies a socket option on POSIX systems
   */
  readonly setsockopt: (
    descriptor: number,
    level: number,
    option: number,
    value: number,
    length: number,
  ) => number

  /**
   * Reads a socket option on POSIX systems
   */
  readonly getsockopt: (
    descriptor: number,
    level: number,
    option: number,
    value: number,
    length: number,
  ) => number
}

/**
 * Wide setsockopt and getsockopt symbol pair
 */
type WideSymbols = {
  /**
   * Applies a socket option on Windows
   */
  readonly setsockopt: (
    socket: bigint,
    level: number,
    option: number,
    value: number,
    length: number,
  ) => number

  /**
   * Reads a socket option on Windows
   */
  readonly getsockopt: (
    socket: bigint,
    level: number,
    option: number,
    value: number,
    length: number,
  ) => number
}

/**
 * Shape of the lazily loaded bun:ffi module
 */
type BunFfiModule = {
  /**
   * Native type enum
   */
  readonly FFIType: {
    /**
     * Signed 32-bit integer
     */
    readonly i32: string

    /**
     * Unsigned 32-bit integer
     */
    readonly u32: string

    /**
     * Unsigned 64-bit integer
     */
    readonly u64: string

    /**
     * Raw pointer
     */
    readonly ptr: string
  }

  /**
   * Opens a native library
   */
  readonly dlopen: <S>(
    path: string,
    symbols: Readonly<Record<string, unknown>>,
  ) => { readonly symbols: S }

  /**
   * Returns a native pointer for a typed array
   */
  readonly ptr: (data: Int32Array) => number
}

/**
 * Resizes Bun UDP socket kernel buffers via bun:ffi
 * @class
 */
export class BunSocketBuffers {
  /**
   * Option definitions indexed by process.platform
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
   * Cached bun:ffi module, or null
   */
  private static ffiModule: BunFfiModule | null = null

  /**
   * Cached POSIX symbol table, or null
   */
  private static narrowSymbols: NarrowSymbols | null = null

  /**
   * Cached Windows symbol table, or null
   */
  private static wideSymbols: WideSymbols | null = null

  /**
   * Socket file descriptor
   */
  private readonly descriptor: number

  /**
   * @param descriptor socket file descriptor
   */
  private constructor(descriptor: number) {
    this.descriptor = descriptor
  }

  /**
   * Creates a buffer sizer for one socket descriptor
   * @param descriptor socket file descriptor
   */
  public static of(descriptor: number): BunSocketBuffers {
    return new BunSocketBuffers(descriptor)
  }

  /**
   * Resizes a socket buffer and returns the granted bytes
   * @param kind receive or send buffer
   * @param size requested bytes
   */
  public resize(kind: RuntimeUdpBufferKind, size: number): number {
    const descriptor = this.descriptor
    if (!Number.isInteger(descriptor) || descriptor < 0) {
      throw new RangeError('Socket descriptor is invalid')
    }

    if (!Number.isInteger(size) || size <= 0 || size > 0x7fffffff) {
      throw new RangeError('Socket buffer size is invalid')
    }

    const platform = BunSocketBuffers.platform()
    const ffi = BunSocketBuffers.loadFfi()
    const option = kind === 'receive' ? platform.receive : platform.send
    const value = Int32Array.of(size)
    const length = Int32Array.of(value.byteLength)

    const failed = platform.wide
      ? BunSocketBuffers.resizeWide(
          ffi,
          descriptor,
          platform,
          option,
          value,
          length,
        )
      : BunSocketBuffers.resizeNarrow(
          ffi,
          descriptor,
          platform,
          option,
          value,
          length,
        )
    if (failed) throw new Error('Socket buffer was not set')

    return Math.floor((value[0] ?? 0) / platform.scale)
  }

  /**
   * Sets and reads back a POSIX socket buffer
   * @param ffi bun:ffi module
   * @param descriptor file descriptor
   * @param platform platform options
   * @param option option number
   * @param value size buffer
   * @param length length buffer
   */
  private static resizeNarrow(
    ffi: BunFfiModule,
    descriptor: number,
    platform: BufferPlatform,
    option: number,
    value: Int32Array,
    length: Int32Array,
  ): boolean {
    const calls = BunSocketBuffers.loadNarrow(ffi, platform)
    const level = platform.level

    return (
      calls.setsockopt(
        descriptor,
        level,
        option,
        ffi.ptr(value),
        value.byteLength,
      ) !== 0 ||
      calls.getsockopt(
        descriptor,
        level,
        option,
        ffi.ptr(value),
        ffi.ptr(length),
      ) !== 0
    )
  }

  /**
   * Applies and reads back a buffer size on Windows
   * @param ffi loaded bun:ffi module
   * @param descriptor socket handle
   * @param platform platform option definitions
   * @param option kernel option identifier
   * @param value size buffer
   * @param length byte length buffer
   */
  private static resizeWide(
    ffi: BunFfiModule,
    descriptor: number,
    platform: BufferPlatform,
    option: number,
    value: Int32Array,
    length: Int32Array,
  ): boolean {
    const calls = BunSocketBuffers.loadWide(ffi, platform)
    const socket = BigInt(descriptor)
    const level = platform.level

    return (
      calls.setsockopt(
        socket,
        level,
        option,
        ffi.ptr(value),
        value.byteLength,
      ) !== 0 ||
      calls.getsockopt(
        socket,
        level,
        option,
        ffi.ptr(value),
        ffi.ptr(length),
      ) !== 0
    )
  }

  /**
   * Option definitions for this OS
   */
  private static platform(): BufferPlatform {
    const platform = BunSocketBuffers.platforms[process.platform]
    if (platform === undefined) {
      throw new Error('Socket buffers are not supported here')
    }

    return platform
  }

  /**
   * Lazily requires bun:ffi at runtime
   */
  private static loadFfi(): BunFfiModule {
    if (BunSocketBuffers.ffiModule !== null) return BunSocketBuffers.ffiModule

    const requireFromModule = createRequire(import.meta.url)
    const specifier = ['bun', 'ffi'].join(':')
    BunSocketBuffers.ffiModule = requireFromModule(specifier) as BunFfiModule
    return BunSocketBuffers.ffiModule
  }

  /**
   * Loads POSIX socket option symbols once
   * @param ffi loaded bun:ffi module
   * @param platform platform option definitions
   */
  private static loadNarrow(
    ffi: BunFfiModule,
    platform: BufferPlatform,
  ): NarrowSymbols {
    if (BunSocketBuffers.narrowSymbols !== null) {
      return BunSocketBuffers.narrowSymbols
    }

    const calls = {
      setsockopt: {
        args: [
          ffi.FFIType.i32,
          ffi.FFIType.i32,
          ffi.FFIType.i32,
          ffi.FFIType.ptr,
          ffi.FFIType.u32,
        ],
        returns: ffi.FFIType.i32,
      },
      getsockopt: {
        args: [
          ffi.FFIType.i32,
          ffi.FFIType.i32,
          ffi.FFIType.i32,
          ffi.FFIType.ptr,
          ffi.FFIType.ptr,
        ],
        returns: ffi.FFIType.i32,
      },
    }

    let failure: unknown = null
    for (const library of platform.libraries) {
      try {
        BunSocketBuffers.narrowSymbols = ffi.dlopen<NarrowSymbols>(
          library,
          calls,
        ).symbols
        return BunSocketBuffers.narrowSymbols
      } catch (cause) {
        failure = cause
      }
    }

    throw new Error('Socket library is missing', { cause: failure })
  }

  /**
   * Loads Windows socket option symbols once
   * @param ffi loaded bun:ffi module
   * @param platform platform option definitions
   */
  private static loadWide(
    ffi: BunFfiModule,
    platform: BufferPlatform,
  ): WideSymbols {
    if (BunSocketBuffers.wideSymbols !== null) {
      return BunSocketBuffers.wideSymbols
    }

    const calls = {
      setsockopt: {
        args: [
          ffi.FFIType.u64,
          ffi.FFIType.i32,
          ffi.FFIType.i32,
          ffi.FFIType.ptr,
          ffi.FFIType.i32,
        ],
        returns: ffi.FFIType.i32,
      },
      getsockopt: {
        args: [
          ffi.FFIType.u64,
          ffi.FFIType.i32,
          ffi.FFIType.i32,
          ffi.FFIType.ptr,
          ffi.FFIType.ptr,
        ],
        returns: ffi.FFIType.i32,
      },
    }

    let failure: unknown = null
    for (const library of platform.libraries) {
      try {
        BunSocketBuffers.wideSymbols = ffi.dlopen<WideSymbols>(
          library,
          calls,
        ).symbols
        return BunSocketBuffers.wideSymbols
      } catch (cause) {
        failure = cause
      }
    }

    throw new Error('Socket library is missing', { cause: failure })
  }
}
