export { examples, TRAVEL, tasks, members, messages, title, line, question, words, speech, upload }
export type { Example, Light }

import type { Signal } from '../../index/arrows/picture'
import { burst, space, spark } from '../../index/film/trail'

/** When the browser calls the function, in seconds */
const CALL = 0.8
/** The front of the wave reaches the other side before its trail fades. */
const TRAVEL = 0.2
/** Where the results start, and how high a row of them is. The arrows count from 40 pixels below the top of a screen. */
const TOP = 204 - 40
const ROW = 48

/** A line of code is lit while it runs */
type Light = [line: number, from: number, to: number]
type Example = {
  name: string
  browser: { code: string; lights: Light[] }
  server: { code: string; lights: Light[] }
  signals: Signal[]
}

const tasks = [
  { title: 'Faster search', added: -1, done: true, at: 1.8 },
  { title: 'Team invites', added: -1, done: true, at: 2.24 },
  { title: 'Release notes', added: 3.7, done: false, at: 4.35 },
]
const members = { at: 1.65, names: ['Leo', 'Mia', 'You'] }
const messages = [
  { from: 'Mia', text: 'Ready to ship?', at: 2.95 },
  { from: 'You', text: 'Ship it!', at: 4.5 },
]
/** You write the title while Mia writes the line below it */
const title = { text: 'Launch notes', from: 2.5, to: 2.9 }
const line = { text: 'Search is now twice as fast.', from: 1.9, to: 4.6 }
const question = 'What’s new?'
const words = ['Search', 'is', 'now', 'twice', 'as', 'fast.'].map((text, i) => ({ text, at: 1.8 + i * 0.52 }))
const speech = [
  { person: 'You', text: 'Book a table for two', from: 1.5, to: 3.66 },
  { person: 'AI', text: 'Done. Seven o’clock.', from: 3.86, to: 6 },
]
const upload = { from: 1.3, to: 4, saved: 4.4 }

const fromBrowser = (at: number, row: number) => spark(at, 0, { w: 0.5, x: 0, y: TOP + ROW * (row + 0.5) }, 1)
const fromServer = (at: number, row: number) => spark(at, 1, { w: 0.5, x: 0, y: TOP + ROW * (row + 0.5) }, 1)
const every = (seconds: number, from: number, to: number) =>
  Array.from({ length: Math.round((to - from) / seconds) }, (_, i) => from + i * seconds)

const call = burst(CALL, 0, { w: 0.5, x: 0, y: 86 - 40 })
/** What travels between the two sides, starting with the call */
const travel = (signals: Signal[]) => [call, ...signals].map(space())
const calls: Light = [2, CALL - 0.3, CALL]
const starts: Light = [0, CALL + TRAVEL, 1.24]

const examples: Example[] = [
  {
    name: 'Live queries',
    browser: {
      code: `import { onLoad } from './App.telefunc'

const live = await onLoad()
show(live.data)
live.onChange(() => show(live.data))`,
      lights: [calls, [3, 2, 2.44], [4, 4.55, 4.8]],
    },
    server: {
      code: `export async function onLoad() {
  const rows = db.select().from(todos)
  return await rows.live()
}`,
      lights: [starts, [2, 1.55, 2.24], [2, 4.1, 4.35]],
    },
    signals: travel(tasks.map(({ at }, i) => fromServer(at, i))),
  },
  {
    name: 'Rooms',
    browser: {
      code: `import { onChat } from './App.telefunc'

const { room, me } = await onChat()
showPeople(room.getParticipants())
room.subscribe(showMessage)
await me.publish({ text: 'Ship it!' })`,
      lights: [calls, [3, 1.85, 2.2], [4, 3.15, 3.4], [5, 4.2, 4.5]],
    },
    server: {
      code: `export async function onChat() {
  const room = await Room.getOrCreate(id)
  Room.allow(room, { publish: true })
  const me = await room.join({ meta: user })
  return { room, me }
}`,
      lights: [starts, [3, 1.3, 1.5], [4, 1.5, 1.7]],
    },
    signals: travel([fromServer(members.at, 0), fromServer(messages[0].at, 1), fromBrowser(messages[1].at, 2)]),
  },
  {
    name: 'Documents',
    browser: {
      code: `import { onEdit } from './App.telefunc'

const { doc } = await onEdit()
const text = doc.getText('notes')
text.observe(() => show(text.toString()))
text.insert(0, 'Launch notes\\n')`,
      lights: [calls, [4, 2.1, 2.4], [5, 2.5, 2.9], [4, 3.1, 4.6]],
    },
    server: {
      code: `export async function onEdit() {
  const room = await Room.getOrCreate(id)
  const doc = await Doc.open({ room, name })
  Doc.allow(doc, { edit: true })
  return { doc }
}`,
      lights: [starts, [2, 1.3, 1.5], [4, 1.5, 1.7]],
    },
    signals: travel([
      fromBrowser(title.from, 0),
      fromBrowser(title.to, 0),
      ...every(0.3, line.from, line.to).map((at) => fromServer(at, 1)),
    ]),
  },
  {
    name: 'Streams',
    browser: {
      code: `import { onNews } from './App.telefunc'

const text = onNews()
for await (const word of text)
  append(word)`,
      lights: [calls, ...words.map(({ at }): Light => [4, at + TRAVEL, at + TRAVEL + 0.22])],
    },
    server: {
      code: `export async function* onNews() {
  const question = 'What’s new?'
  yield* ai.streamText({ question })
}`,
      lights: [starts, ...words.map(({ at }): Light => [2, at - 0.22, at])],
    },
    signals: travel(words.map(({ at }) => fromServer(at, 0))),
  },
  {
    name: 'Channels',
    browser: {
      code: `import { onTalk } from './App.telefunc'

const channel = await onTalk()
record((data) => channel.sendBinary(data))
channel.listenBinary(play)`,
      lights: [calls, [3, speech[0].from, speech[0].to], [4, speech[1].from + TRAVEL, speech[1].to + TRAVEL]],
    },
    server: {
      code: `export async function onTalk() {
  const channel = new Channel()
  channel.listenBinary(hear)
  speak((data) => channel.sendBinary(data))
  return channel.client
}`,
      lights: [starts, [2, speech[0].from + TRAVEL, speech[0].to + TRAVEL], [3, speech[1].from, speech[1].to]],
    },
    signals: travel([
      ...every(0.25, speech[0].from, speech[0].to).map((at) => fromBrowser(at, 0)),
      ...every(0.25, speech[1].from, speech[1].to).map((at) => fromServer(at, 1)),
    ]),
  },
  {
    name: 'Files',
    browser: {
      code: `import { onUpload } from './App.telefunc'

const file = await pickFile()
const name = await onUpload(file)
show(\`Saved \${name}\`)`,
      lights: [
        [3, CALL - 0.3, upload.to],
        [4, upload.saved + TRAVEL, upload.saved + 0.5],
      ],
    },
    server: {
      code: `export async function onUpload(file: File) {
  const path = \`uploads/\${randomUUID()}\`
  await writeFile(path, file.stream())
  return file.name
}`,
      lights: [starts, [2, upload.from, upload.to], [3, upload.saved - 0.2, upload.saved]],
    },
    signals: travel([
      ...every(0.3, upload.from, upload.to).map((at) => fromBrowser(at, 0)),
      fromServer(upload.saved, 1),
    ]),
  },
]
