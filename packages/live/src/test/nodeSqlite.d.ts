// TODO: remove once `@types/node` is 24.5 or later (https://github.com/DefinitelyTyped/DefinitelyTyped/pull/73669).
import 'node:sqlite'

declare module 'node:sqlite' {
  interface StatementSync {
    setReturnArrays(enabled: boolean): void
  }
}
