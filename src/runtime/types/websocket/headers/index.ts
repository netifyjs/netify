/**
 * Structural header initialiser accepted by Web Fetch Headers
 */
export type RuntimeHeadersInit =
  | Headers
  | readonly (readonly [string, string])[]
  | Readonly<Record<string, string>>
