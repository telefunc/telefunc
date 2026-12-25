import 'node:sqlite'

declare module 'node:sqlite' {
  interface StatementSync {
    /** In `@types/node` from 24.5 on. */
    setReturnArrays(enabled: boolean): void
  }
}
