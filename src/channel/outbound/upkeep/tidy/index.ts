/**
 * Something that tidies itself on a slow shared timer
 */
export type Tidy = {
  /**
   * Tidies up and says whether it wants another visit
   */
  tidy(): boolean
}
