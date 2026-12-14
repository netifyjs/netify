/**
 * Readiness predicate returning true for a healthy dependency
 */
export type ProbeCheck = () => boolean | Promise<boolean>
