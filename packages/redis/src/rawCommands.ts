// The commands the backend sends without a script: each one's Redis name, whether
// its reply's bulk strings stay bytes, and its reply as the backend reads it.
export { RAW_COMMANDS, type RawCommand }

import { bytes, list, number, text, texts, twoOf } from './replies.js'

/** The commands sent without a script, each a read or PUBLISH: a failed one wrote nothing. */
type RawName = 'get' | 'hget' | 'hkeys' | 'hmget' | 'publish' | 'smembers' | 'sscan' | 'zrangebylex'

type RawCommand<Output> = {
  readonly kind: 'raw'
  readonly name: RawName
  /** Its reply's bulk strings stay bytes. */
  readonly bytes: boolean
  parse(reply: unknown): Output
}

const raw = <Output>(name: RawName, bytes: boolean, parse: (reply: unknown) => Output): RawCommand<Output> => ({
  kind: 'raw',
  name,
  bytes,
  parse,
})

function bytesOrNull(reply: unknown): Buffer | null {
  if (reply === null) return null
  return bytes(reply)
}

function textOrNull(reply: unknown): string | null {
  if (reply === null) return null
  return text(reply)
}

/** A page of SSCAN: the cursor of the next page, `'0'` after the last, and
 *  the members of this one. */
function scanPage(reply: unknown): [cursor: string, members: string[]] {
  const [cursor, members] = twoOf(list(reply))
  return [text(cursor), texts(members)]
}

/** By what they read: `getBytes` is GET, its reply bytes. */
const RAW_COMMANDS = {
  getBytes: raw('get', true, bytesOrNull),
  hget: raw('hget', false, textOrNull),
  hgetBytes: raw('hget', true, bytesOrNull),
  hkeys: raw('hkeys', false, texts),
  hmget: raw('hmget', false, (reply) => list(reply).map(textOrNull)),
  publish: raw('publish', false, number),
  smembers: raw('smembers', false, texts),
  sscan: raw('sscan', false, scanPage),
  zrangebylex: raw('zrangebylex', false, texts),
}
