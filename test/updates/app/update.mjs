import assert from 'node:assert/strict'
import { once } from 'node:events'
import { join } from 'node:path'
import { Worker } from 'node:worker_threads'
import { createClient } from 'telefunc/client'
import '@telefunc/room/client'
import '@telefunc/yjs/client'
import live from '@telefunc/live/package.json' with { type: 'json' }

await import(live.telefunc.client)
const [publishedDir, nextDir, backend] = process.argv.slice(2)

async function start(dir, version) {
  const worker = new Worker(join(dir, 'server.mjs'), { workerData: { backend, version } })
  const [url] = await once(worker, 'message')
  const api = createClient({ url })
  const { room, doc } = await api.onOpen()
  return { api, room, doc, stop: () => worker.terminate() }
}

console.log('Joining the same room on both servers')
const published = await start(publishedDir, 'published')
const alice = await published.room.join({ meta: { name: 'Alice' } })
const joined = new Promise((resolve) => published.room.onJoin(resolve))
const next = await start(nextDir, 'next')
const bob = await next.room.join({ meta: { name: 'Bob' } })
assert.equal((await joined).meta.name, 'Bob')
for (const { room } of [published, next]) {
  assert.equal(room.meta.title, 'published')
  const names = room.getParticipants().map((p) => p.meta.name)
  assert.deepEqual(names.sort(), ['Alice', 'Bob'])
}
assert.equal(await published.api.onHosting(), true)
assert.equal(await next.api.onHosting(), false)

console.log('Sending messages and a broadcast across servers')
const onPublished = messages(published.room, 4)
const onNext = messages(next.room, 4)
await alice.publish(1)
await bob.publish(2)
await alice.publish(3)
await bob.publish(4)
assert.deepEqual(await onPublished, [1, 2, 3, 4])
assert.deepEqual(await onNext, [1, 2, 3, 4])
alice.listen((message) => 'Alice got ' + message)
assert.equal(await bob.send(alice.id, 'mail', { ack: true }), 'Alice got mail')

await next.api.onPublish()
assert.deepEqual(await published.api.onNews(), [42])

console.log('Calling streams and refreshing a live query')
assert.deepEqual(await Array.fromAsync(published.api.onStream()), ['hello', 'published'])
assert.deepEqual(await Array.fromAsync(next.api.onStream()), ['hello', 'next'])

if (import.meta.dirname === publishedDir) await liveQuery(next.api, published.api)
else await liveQuery(published.api, next.api)

console.log('Editing the same document on both servers')
const left = published.doc.getText('body')
const right = next.doc.getText('body')
const read = new Promise((resolve) => right.observe(resolve))
left.insert(0, 'Hello')
await read
assert.equal(right.toString(), 'Hello')
const reply = new Promise((resolve) => left.observe(resolve))
right.insert(5, ' Bob')
await reply
assert.equal(left.toString(), 'Hello Bob')

console.log('Handing over and stopping the published server')
await published.api.onHandOver()
await alice.leave()
await published.doc.leave()
await published.stop()
await next.api.onTakeOver()
assert.equal(await next.api.onHosting(), true)
const continued = messages(next.room, 1)
await bob.publish(5)
assert.deepEqual(await continued, [5])
right.insert(9, '.')
await next.doc.leave()
await next.api.onSave()
await bob.leave()
await next.api.onHandOver()
await next.stop()

console.log('Opening the room and saved document after rollback')
const rollback = await start(publishedDir, 'rollback')
assert.equal(rollback.room.meta.title, 'next')
assert.equal(await rollback.api.onHosting(), true)
assert.equal(rollback.doc.getText('body').toString(), 'Hello Bob.')
const me = await rollback.room.join({ meta: { name: 'Alice' } })
const again = messages(rollback.room, 1)
await me.publish(6)
assert.deepEqual(await again, [6])
await rollback.stop()

// The clients would keep trying to reconnect to the stopped servers.
process.exit(0)

async function messages(room, count) {
  const received = []
  for await (const { data } of room.messages()) {
    received.push(data)
    if (received.length === count) break
  }
  return received
}

async function liveQuery(reader, writer) {
  const todos = await reader.onTodos()
  assert.deepEqual(todos.data, [])
  const changed = new Promise((resolve) => todos.onChange(resolve))
  await writer.onAdd()
  await changed
  assert.deepEqual(todos.data, [{ title: backend }])
  await todos.close()
}
