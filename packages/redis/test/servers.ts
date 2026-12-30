// Another server on the same store, as the store specs run one: a process of its own, on the built packages. And the
// store's records the specs read or write.
export {
  atAnotherServer,
  atDocumentServer,
  joinedByAnotherServer,
  incarnationOf,
  hostingLease,
  lapseLease,
  endLease,
  lapsedLease,
  lapseHead,
  leaveRecordBytes,
}

import { execFile } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import type { Redis } from 'ioredis'

/** What `work` prints, run on room `id` by another server: a process of its own, on the built packages, which then
 *  stops. */
async function atAnotherServer(host: string, id: string, work: string): Promise<string[]> {
  const server = `
import { Redis } from 'ioredis'
import { Room } from '@telefunc/room'
import { installRedis } from '@telefunc/redis'
const redis = new Redis({ host: process.argv[1], username: 'telefunc', password: 'pw' })
installRedis(redis)
const id = process.argv[2]
${work}
process.exit(0)
`
  const cwd = fileURLToPath(new URL('..', import.meta.url))
  const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', server, host, id], {
    cwd,
  })
  return stdout.trim().split('\n')
}

/** A document's server also has the app's own connection for its load and save callbacks. */
function atDocumentServer(host: string, id: string, work: string) {
  return atAnotherServer(host, id, `const app = new Redis({ host: process.argv[1] })\n${work}`)
}

/** A participant that another server joined to room `id` with `options` under its own lease, which it then left
 *  behind, as a server that stopped does: the participant's id. */
async function joinedByAnotherServer(
  host: string,
  id: string,
  options: { identity?: string; hidden?: boolean } = {},
): Promise<string> {
  const printed = await atAnotherServer(host, id, `console.log((await Room.join(id, ${JSON.stringify(options)})).id)`)
  const participant = printed.at(-1)
  if (participant === undefined || participant === '') throw new Error(`the other server joined no one: ${printed}`)
  return participant
}

/** The incarnation whose cells are `values`. */
function incarnationOf(values: string): string {
  return values.slice(0, -':values'.length)
}

/** The incarnation's cells of room `id` and the lease that hosts `member`, as the store holds them. */
async function hostingLease(admin: Redis, id: string, member: string): Promise<{ values: string; lease: string }> {
  const [values] = await admin.keys(`tf:0:room:{${id}}:g:*:values`)
  if (values === undefined) throw new Error(`room ${id} has no cells`)
  const mark = (await admin.hkeys(values)).find((key) => key.startsWith('sm:') && key.endsWith(`:${member}`))
  const lease = mark?.split(':')[1]
  if (lease === undefined) throw new Error(`no lease hosts ${member}`)
  return { values, lease }
}

/** `lease` of the incarnation whose cells are `values` had its last call, which lapsed, as a stopped server's does: the
 *  next call that finds it ends it. */
async function lapseLease(admin: Redis, values: string, lease: string): Promise<void> {
  await writeLapsedCell(admin, values, `session:${lease}`, 'last-call')
}

/** Ends `lease`, as a reap does before it removes what the lease hosted. */
async function endLease(admin: Redis, values: string, lease: string): Promise<void> {
  const incarnation = incarnationOf(values)
  const key = `session:${lease}`
  await admin.hdel(values, key)
  await admin.hdel(`${incarnation}:versions`, key)
  await admin.zrem(`${incarnation}:cells`, key)
  await admin.hdel(`${incarnation}:lapses`, key)
  await writeLapsedCell(admin, values, `session:ended:${lease}`, '')
}

/** Writes a lapsed cell as the backend writes one. */
async function writeLapsedCell(admin: Redis, values: string, key: string, bytes: string): Promise<void> {
  const incarnation = incarnationOf(values)
  await admin.zadd(`${incarnation}:cells`, 0, key)
  await admin.hset(values, key, bytes)
  await admin.hset(`${incarnation}:versions`, key, crypto.randomUUID())
  await admin.hset(`${incarnation}:lapses`, key, '0')
}

/** A lease of another server in room `id` whose last call lapsed, hosting nothing: a call that finds a participant
 *  there reaps it. Whether it is still there. */
async function lapsedLease(admin: Redis, id: string): Promise<() => Promise<boolean>> {
  const [values] = await admin.keys(`tf:0:room:{${id}}:g:*:values`)
  if (values === undefined) throw new Error(`room ${id} has no cells`)
  await lapseLease(admin, values, 'lapsed')
  return async () => (await admin.hkeys(values)).some((key) => key.startsWith('session:') && key.endsWith(':lapsed'))
}

/** Room `id`'s head lapsed, as it does once no server is left to close the room or to push the lapse out. */
async function lapseHead(admin: Redis, id: string): Promise<void> {
  const key = `tf:0:room:{${id}}:head`
  const stored = await admin.get(key)
  if (stored === null) throw new Error(`room ${id} has no head`)
  await admin.set(key, JSON.stringify({ ...JSON.parse(stored), exp: 0 }), 'KEEPTTL')
}

/** The bytes of the leave record that removing participant `id` with `reason` publishes. */
function leaveRecordBytes(id: string, reason: string, hidden: boolean): number {
  const leave: Record<string, unknown> = { __r: 'leave', id, cause: 'removed', reason }
  if (hidden) leave.hidden = true
  return Buffer.byteLength(JSON.stringify(leave))
}
