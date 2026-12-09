export { formatTelefuncId }
export type { TelefuncId }

type TelefuncId = {
  telefunctionName: string
  /** Absent for a telefunction passed in `telefunctions`. */
  telefuncFilePath?: string
}

function formatTelefuncId({ telefunctionName, telefuncFilePath }: TelefuncId): string {
  return `${telefunctionName}() (${telefuncFilePath ?? '`telefunctions`'})`
}
