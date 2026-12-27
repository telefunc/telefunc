export { collationOf, sameEquality, lowerCase, upperCase, foldAscii }
export type { Collation }

/** How texts compare. */
type Collation = {
  /** Where it comes from, which tells the one a comparison uses (`PRECEDENCE`): a `COLLATE` (`explicit`), a column
   *  (`implicit`), or neither (`default`). SQLite's functions drop the one of a column they're given (`column`). */
  source: 'explicit' | 'implicit' | 'column' | 'default'
  /** It orders texts by their code points, the one order JavaScript reproduces. */
  orderable: boolean
  /** A nondeterministic one can call different strings equal. */
  deterministic: boolean
  /** SQLite's `NOCASE`: texts compare as if their ASCII letters were lower case. */
  foldsAscii?: boolean
  /** Which letters `lower()`, `upper()` and a `LIKE` that ignores case change, `undefined` when it isn't known: ASCII ones
   *  only, or every letter, as the language of a locale does: Turkish has an `ı`, and Lithuanian keeps the dot of an `Ì`. */
  casing?: 'ascii' | 'en' | 'tr' | 'lt'
}

const PRECEDENCE: Record<Collation['source'], number> = { explicit: 2, implicit: 1, column: 1, default: 0 }

/** The collation a comparison of texts of two uses, `a` the left one's. */
function collationOf(a: Collation, b: Collation): Collation {
  if (PRECEDENCE[b.source] > PRECEDENCE[a.source]) return b
  return a
}

/** Whether both call the same texts equal. */
function sameEquality(a: Collation, b: Collation): boolean {
  return a.deterministic === b.deterministic && a.foldsAscii === b.foldsAscii
}

/** Letters whose case the databases, and versions of one, don't all change alike, and marks that change with others. */
const ODD_LETTER = /[ßŉİ\u0300-\u036f]/
/** ASCII, Latin and Cyrillic letters, whose case they do. */
const KNOWN_LETTERS = /^[\0-\u017f\u0400-\u052f]*$/

/** `lower(text)` under `collation`; `undefined` when it isn't known. */
function lowerCase(text: string, { casing }: Collation): string | undefined {
  if (casing === 'ascii') return foldAscii(text)
  if (!casing || !isCaseKnown(text)) return undefined
  return text.toLocaleLowerCase(casing)
}

/** `upper(text)` under `collation`; `undefined` when it isn't known. */
function upperCase(text: string, { casing }: Collation): string | undefined {
  if (casing === 'ascii') return text.replace(/[a-z]/g, (letter) => letter.toUpperCase())
  if (!casing || !isCaseKnown(text)) return undefined
  return text.toLocaleUpperCase(casing)
}

/** Whether every letter of `text` with a case is one of `KNOWN_LETTERS`. */
function isCaseKnown(text: string): boolean {
  if (ODD_LETTER.test(text)) return false
  return (
    KNOWN_LETTERS.test(text) || [...text].every((c) => KNOWN_LETTERS.test(c) || c.toLowerCase() === c.toUpperCase())
  )
}

/** `text` with its ASCII letters in lower case, as SQLite compares names and `NOCASE` values. */
function foldAscii(text: string): string {
  return text.replace(/[A-Z]/g, (c) => c.toLowerCase())
}
