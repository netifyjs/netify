import type {
  RuntimeXmlDocument,
  RuntimeXmlValue,
} from '../../../types/index.ts'
import { XmlSafety } from '../../../xml/index.ts'

/**
 * An element that hasn't closed yet
 */
type OpenElement = {
  /**
   * Its tag
   */
  readonly name: string

  /**
   * Attributes and children so far
   */
  readonly fields: Record<string, RuntimeXmlValue>

  /**
   * Text kept so far
   */
  text: string

  /**
   * Text since the last child
   */
  run: string

  /**
   * Whether it has an attribute
   */
  attributed: boolean

  /**
   * Whether it has a child
   */
  nested: boolean
}

/**
 * Builds the same plain object Bun makes of a document
 * @class
 */
export class XmlTree {
  /**
   * Anything besides XML's own whitespace
   */
  private static readonly visible: RegExp = /[^ \t\n\r]/

  /**
   * What was read so far
   */
  public readonly document: RuntimeXmlDocument

  /**
   * Elements still open, outermost first
   */
  private readonly open: OpenElement[]

  /**
   * Starts an empty document
   */
  public constructor() {
    const root = XmlTree.element('')
    this.document = root.fields
    this.open = [root]
  }

  /**
   * Opens an element
   * @param name its tag
   * @param attributes its attributes
   */
  public enter(
    name: string,
    attributes: Readonly<Record<string, string>>,
  ): void {
    if (XmlSafety.shared.isForbiddenKey(name)) {
      throw new Error('XML tag is not allowed')
    }

    const element = XmlTree.element(name)
    for (const [key, value] of Object.entries(attributes)) {
      if (XmlSafety.shared.isForbiddenKey(key)) {
        throw new Error('XML attribute is not allowed')
      }

      element.fields[`@${key}`] = value
      element.attributed = true
    }

    const parent = this.open.at(-1)
    if (parent !== undefined) XmlTree.nest(parent)

    this.open.push(element)
  }

  /**
   * Adds text to the innermost element
   * @param text the text
   */
  public write(text: string): void {
    const element = this.open.at(-1)
    if (element !== undefined) element.run += text
  }

  /**
   * Closes the innermost element
   */
  public leave(): void {
    const element = this.open.pop()
    const parent = this.open.at(-1)
    if (element === undefined || parent === undefined) return

    const value = XmlTree.valueOf(element)
    const existing = parent.fields[element.name]
    if (existing === undefined) parent.fields[element.name] = value
    else if (Array.isArray(existing)) existing.push(value)
    else parent.fields[element.name] = [existing, value]
  }

  /**
   * An element with nothing in it
   * @param name its tag
   */
  private static element(name: string): OpenElement {
    return {
      name,
      fields: Object.create(null) as Record<string, RuntimeXmlValue>,
      text: '',
      run: '',
      attributed: false,
      nested: false,
    }
  }

  /**
   * Notes a child and keeps the text before it
   * @param element the parent
   */
  private static nest(element: OpenElement): void {
    if (XmlTree.visible.test(element.run)) element.text += element.run
    element.run = ''
    element.nested = true
  }

  /**
   * Text on its own, or an object
   * @param element the closed element
   */
  private static valueOf(element: OpenElement): RuntimeXmlValue {
    if (element.nested) XmlTree.nest(element)
    else element.text = element.run

    if (!element.nested && !element.attributed) return element.text
    if (element.text.length > 0) element.fields['#text'] = element.text

    return element.fields
  }
}
