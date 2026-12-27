export { dateTimeOf, DATE_TIME_TYPES }

const DATE_TIME_TYPES = new Set(['timestamptz', 'timestamp', 'date'])

/** A date and time's fields, as written. */
type DateTime = Record<'year' | 'month' | 'day' | 'hour' | 'minute' | 'second', string>

// `2026-11-10 08:00:00.5+01`, `2026-11-10T07:00:00.500Z`, `2026-11-10`
const DATE_TIME =
  /^(\d{4,})-(\d\d)-(\d\d)(?:[ T](\d\d):(\d\d)(?::(\d\d)(?:\.(\d{1,6}))?)?)?\s*(Z|[+-]\d\d(?::\d\d){0,2})?$/i

/** A date, a `timestamp` or a `timestamptz` as microseconds since the epoch; `undefined` for another type. Postgres
 *  ignores a zone written into a `timestamp` (without time zone) value, which JavaScript can't tell apart. */
function dateTimeOf(text: string, type: string): bigint | undefined {
  const times = parsed.get(type)
  if (!times) return undefined
  if (!times.has(text)) {
    if (times.size === MAX_PARSED) times.clear()
    times.set(text, microseconds(text, type === 'timestamptz', type === 'date'))
  }
  return times.get(text)
}

/** The times read last, by type and text: a change is compared with every open list. */
const parsed = new Map([...DATE_TIME_TYPES].map((type) => [type, new Map<string, bigint | undefined>()]))
const MAX_PARSED = 10_000

/** The UTC time of a date and time, the year as written (`Date.UTC()` reads 0 to 99 as 1900 to 1999); `undefined`
 *  beyond the dates JavaScript holds. */
function utcMilliseconds({ year, month, day, hour, minute, second }: DateTime) {
  const date = new Date(0)
  date.setUTCFullYear(Number(year), Number(month) - 1, Number(day))
  date.setUTCHours(Number(hour), Number(minute), Number(second))
  const time = date.getTime()
  if (Number.isNaN(time)) return undefined
  return time
}

/** A zone that is UTC: `Z`, `+00`, `-00:00`, … */
const UTC_ZONE = /^(Z|[+-]00(:00)*)$/i

function microseconds(text: string, withZone: boolean, dateOnly: boolean): bigint | undefined {
  const m = DATE_TIME.exec(text.trim())
  if (!m) return undefined
  // The year, month and day always match.
  const [, year = '', month = '', day = '', hour = '0', minute = '0', second = '0', fraction = '', zone] = m
  const utc = utcMilliseconds({ year, month, day, hour, minute, second })
  if (utc === undefined) return undefined
  if (dateOnly) return BigInt(utc)
  // A value without a zone is read in the session's time zone, which isn't known here.
  if (withZone && zone === undefined) return undefined
  if (!withZone && zone !== undefined && !UTC_ZONE.test(zone)) return undefined
  const micros = BigInt(utc) * BigInt(1000) + BigInt(fraction.padEnd(6, '0'))
  if (!withZone || zone === undefined || zone.toUpperCase() === 'Z') return micros
  const [h = '0', mm = '0', ss = '0'] = zone.slice(1).split(':')
  const offset = BigInt((Number(h) * 3600 + Number(mm) * 60 + Number(ss)) * 1_000_000)
  if (zone.startsWith('-')) return micros + offset
  return micros - offset
}
