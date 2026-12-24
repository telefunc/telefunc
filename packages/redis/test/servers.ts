// Another server on the same store, as the store specs run one: a process of its own, on the built packages. And the
// store's records the specs read or write.
export { atAnotherServer, joinedByAnotherServer, hostingLease, lapsedLease, leaveRecordBytes }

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
installRedis(new Redis({ host: process.argv[1], username: 'telefunc', password: 'pw' }))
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

/** The incarnation's cells of room `id` and the lease that hosts `member`, as the store holds them. */
async function hostingLease(admin: Redis, id: string, member: string): Promise<{ values: string; lease: string }> {
  const [values] = await admin.keys(`tf:0:room:{${id}}:g:*:values`)
  if (values === undefined) throw new Error(`room ${id} has no cells`)
  const mark = (await admin.hkeys(values)).find((key) => key.startsWith('sm:') && key.endsWith(`:${member}`))
  const lease = mark?.split(':')[1]
  if (lease === undefined) throw new Error(`no lease hosts ${member}`)
  return { values, lease }
}

/** A lease of another server in room `id` that lapsed, hosting nothing, written as the backend writes a cell: a call
 *  that finds a participant there reaps it. Whether it is still there. */
async function lapsedLease(admin: Redis, id: string): Promise<() => Promise<boolean>> {
  const [values] = await admin.keys(`tf:0:room:{${id}}:g:*:values`)
  if (values === undefined) throw new Error(`room ${id} has no cells`)
  const incarnation = values.slice(0, -':values'.length)
  const key = 'session:lapsed'
  await admin.zadd(`${incarnation}:cells`, 0, key)
  await admin.hset(values, key, '')
  await admin.hset(`${incarnation}:versions`, key, '1')
  await admin.hset(`${incarnation}:lapses`, key, '0')
  return async () => (await admin.hexists(values, key)) === 1
}

/** The bytes of the leave record that removing participant `id` with `reason` publishes. */
function leaveRecordBytes(id: string, reason: string, hidden: boolean): number {
  const leave: Record<string, unknown> = { __r: 'leave', id, cause: 'removed', reason }
  if (hidden) leave.hidden = true
  return Buffer.byteLength(JSON.stringify(leave))
}
