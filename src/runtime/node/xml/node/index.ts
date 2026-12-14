/**
 * Element node emitted by @eksml/xml
 */
export type EksmlNode = {
  /**
   * Element tag name
   */
  readonly tagName: string

  /**
   * Element attributes, or null
   */
  readonly attributes: Readonly<Record<string, string>> | null

  /**
   * Child elements and text segments
   */
  readonly children: readonly (EksmlNode | string)[]
}
