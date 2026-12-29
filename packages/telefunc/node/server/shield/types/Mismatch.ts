export { Mismatch }
export type { Issue }

import { isProduction } from '../../../../utils/isProduction.js'
import { getTypeName } from './getTypeName.js'

/** The form that Standard Schema gives it */
type Issue = { message: string; path: PropertyKey[] }

/** Why a value isn't of its type, and where in it */
class Mismatch {
  /** From the inside out */
  private readonly path: PropertyKey[] = []

  /** Without `expected`, there should be no value. A `message` says it better than the two. */
  constructor(
    private readonly value: unknown,
    private readonly expected?: { name: string },
    private readonly message?: string,
  ) {}

  /** What was refused is at `key` of an object or a list. */
  at(key: PropertyKey): this {
    this.path.push(key)
    return this
  }

  /** The same for a key that the page chose: it can hold a secret, as a value can. */
  atUnknownKey(key: string): this {
    if (isProduction()) return this.at('(a key)')
    return this.at(key)
  }

  toIssue(): Issue {
    return { message: this.getMessage(), path: this.path.toReversed() }
  }

  private getMessage(): string {
    if (this.message !== undefined) return this.message
    const got = getTypeName(this.value)
    if (!this.expected) return `Unexpected \`${got}\``
    const { name } = this.expected
    if (name === got) return `Expected \`${name}\` with other fields`
    return `Expected \`${name}\`, got \`${got}\``
  }
}
