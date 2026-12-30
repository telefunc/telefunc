export type { TelefuncFiles }
export type { Telefunction }

type Telefunction = {
  (...args: unknown[]): Promise<unknown> | AsyncGenerator<unknown>
  /** The root that the build saw. The server may run elsewhere, as with `next dev apps/demo`. */
  _appRootDir?: string
}
type FileExports = Record<string, unknown>
type TelefuncFiles = Record<string, FileExports>
