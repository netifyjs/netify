import { TestGroup } from '../group/index.ts'
import { TestMocks } from '../mocks/index.ts'

export {
  after as afterAll,
  afterEach,
  before as beforeAll,
  beforeEach,
} from 'node:test'
export { expectOn as expect } from '../expect/index.ts'

/**
 * Declares tests and groups of them
 */
export const { test, describe } = new TestGroup()

/**
 * Watches methods and puts them back
 */
export const mock: TestMocks = new TestMocks()

/**
 * Watches a method
 */
export const { spyOn } = mock
