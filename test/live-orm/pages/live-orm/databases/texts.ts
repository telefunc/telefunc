export { texts }

import { derived, type Live } from '@telefunc/live'

/** The texts of a live read's rows. */
function texts(rows: Live<{ text: string }[]>): Live<string[]> {
  return derived(() => rows.data.map((row) => row.text))
}
