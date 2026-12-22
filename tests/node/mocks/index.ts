import { ModuleMocker } from 'jest-mock'

/**
 * Bun's mocks on Node
 * @class
 */
export class TestMocks {
  /**
   * Keeps track of what was replaced
   */
  private readonly mocker: ModuleMocker

  /**
   * Watches a method
   */
  public readonly spyOn: ModuleMocker['spyOn']

  /**
   * Starts with nothing replaced
   */
  public constructor() {
    this.mocker = new ModuleMocker(globalThis)
    this.spyOn = this.mocker.spyOn.bind(this.mocker)
  }

  /**
   * Puts every watched method back
   */
  public restore(): void {
    this.mocker.restoreAllMocks()
  }
}
