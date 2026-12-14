/**
 * Acceptable certificate or key input for TLS configuration
 */
export type RuntimeTlsSource =
  | string
  | Uint8Array
  | ArrayBuffer
  | Blob
  | readonly (string | Uint8Array | ArrayBuffer | Blob)[]
