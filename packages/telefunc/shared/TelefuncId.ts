export { formatTelefuncId }
export type { TelefuncId }

type TelefuncId = {
  telefunctionName: string
  telefuncFilePath: string
}

function formatTelefuncId({ telefunctionName, telefuncFilePath }: TelefuncId): string {
  return `${telefunctionName}() (${telefuncFilePath || '`telefunctions`'})`
}
