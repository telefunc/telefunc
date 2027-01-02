export { examples, records, TRAVEL, orders, members, messages, day, hour, question, words, speech, upload }
export type { Light }

import type { Signal } from '../arrows/picture'
import { burst, space, spark } from './signals'
import type { Line } from './Lines'

/** When the browser calls the function, in seconds */
const CALL = 0.8
/** The front of the wave reaches the other side before its trail fades. */
const TRAVEL = 0.2
/** From the lower edge of a screen up to where the results start, and how high they are, in pixels */
const TOP = 168
const HEIGHT = 152

/** A line of code is lit while it runs */
type Light = [line: number, from: number, to: number]
type Example = {
  name: string
  /** What comes out of it, for those who don't see the picture */
  outcome: string
  browser: { code: string; lights: Light[] }
  server: { code: string; lights: Light[] }
  signals: Signal[]
}

/** How many there are, and since when your server knows */
const orders = [
  { count: 128, at: 1.6 },
  { count: 129, at: 3.1 },
  { count: 130, at: 4.6 },
]
const members = { at: 1.65, names: ['Leo', 'Ben', 'Mia'] }
const messages = [
  { from: 'Mia', text: 'Ready to ship?', at: 2.95 },
  { from: 'Ben', text: 'Ship it!', at: 4.5 },
]
/** Mia writes the day while you write the time */
const day = { text: 'Friday', from: 2.2, to: 4.4 }
const hour = { text: 'noon', from: 2.8, to: 4 }
const question = 'What’s new?'
const words = ['Search', 'is', 'now', 'twice', 'as', 'fast.'].map((text, i) => ({ text, at: 1.8 + i * 0.52 }))
/** A live call: both can talk at the same time. */
const speech = [
  { person: 'Ben', text: 'Book a table for two', from: 1.5, to: 3 },
  { person: 'AI', text: 'Mhm.', from: 2.2, to: 2.55 },
  { person: 'AI', text: 'Sure, at seven o’…', from: 3.2, to: 4.5 },
  { person: 'Ben', text: 'Make it eight', from: 3.9, to: 4.9 },
  { person: 'AI', text: 'Eight it is.', from: 5.1, to: 6 },
]
const yours = speech.filter(({ person }) => person === 'Ben')
const answers = speech.filter(({ person }) => person === 'AI')
const upload = { from: 1.3, to: 4, saved: 4.4 }

/** What your server has of each example */
const records: Record<string, Line[]> = {
  'Live queries': [
    { name: '126', text: 'Coffee beans', note: '€14', at: -2 },
    { name: '127', text: 'Desk lamp', note: '€42', at: -2 },
    { name: '128', text: 'Running shoes', note: '€89', at: -2 },
    { name: '129', text: 'Rain jacket', note: '€120', at: orders[1].at - 0.3 },
    { name: '130', text: 'Teapot', note: '€28', at: orders[2].at - 0.3 },
  ],
  Rooms: [
    { name: 'Leo', text: 'is here', at: -2 },
    { name: 'Mia', text: 'is here', at: -2 },
    { name: 'Ben', text: 'is here', at: 1.4 },
    { name: 'Mia', text: messages[0].text, at: messages[0].at },
    { name: 'Ben', text: messages[1].text, at: messages[1].at + TRAVEL },
  ],
  Documents: [
    { name: 'Text', text: 'Meet … at …', at: 1.2 },
    { name: 'Mia', text: day.text, at: day.from, to: day.to },
    { name: 'Ben', text: hour.text, at: hour.from + TRAVEL, to: hour.to + TRAVEL },
  ],
  Streams: words.map(({ text, at }, i) => ({ name: `${i + 1}`, text, at: at - 0.2 })),
  Channels: speech.map(({ person, text, from, to }) => {
    const late = TRAVEL * Number(person === 'Ben')
    return { name: person, text, at: from + late, to: to + late }
  }),
  Files: [
    { name: 'Part 1', text: '4 MB', note: '33%', at: 2.2 },
    { name: 'Part 2', text: '8 MB', note: '67%', at: 3.1 },
    { name: 'Part 3', text: '12 MB', note: '100%', at: 4 },
    { name: 'Saved', text: 'uploads/7f3a91c2', at: upload.saved - 0.1 },
  ],
}

/** `height` is where on the picture it starts: 0 is its top, and 1 its bottom */
const fromBrowser = (at: number, height = 0.5) => spark(at, 0, TOP - HEIGHT * height)
const fromServer = (at: number, height = 0.5) => spark(at, 1, TOP - HEIGHT * height)
const every = (seconds: number, from: number, to: number) =>
  Array.from({ length: Math.round((to - from) / seconds) }, (_, i) => from + i * seconds)

const call = burst(CALL, 0, 282)
/** What travels between the two sides, starting with the call */
const travel = (signals: Signal[]) => [call, ...signals].map(space())
const calls: Light = [2, CALL - 0.3, CALL]
const starts: Light = [0, CALL + TRAVEL, 1.24]

const examples: Example[] = [
  {
    name: 'Live queries',
    outcome: 'The number of today’s orders goes up with each new order.',
    browser: {
      code: `import { onLoad } from './App.telefunc'

const live = await onLoad()
show(live.data)
live.onChange(() => show(live.data))`,
      lights: [calls, [3, 1.8, 2.1], [4, 3.3, 3.6], [4, 4.8, 5.1]],
    },
    server: {
      code: `export async function onLoad() {
  const filter = eq(orders.day, today)
  return db.$count(orders, filter).live()
}`,
      lights: [starts, [2, 1.35, 1.6], [2, 2.85, 3.1], [2, 4.35, 4.6]],
    },
    signals: travel(orders.map(({ at }) => fromServer(at))),
  },
  {
    name: 'Rooms',
    outcome: 'Leo, Ben and Mia are in the room. Mia asks “Ready to ship?”, and Ben answers “Ship it!”',
    browser: {
      code: `import { onJoinChat } from './App.telefunc'

const { room, me } = await onJoinChat()
showPeople(room.getParticipants())
room.subscribe(showMessage)
await me.publish({ text: 'Ship it!' })`,
      lights: [calls, [3, 1.85, 2.2], [4, 3.15, 3.4], [5, 4.2, 4.5]],
    },
    server: {
      code: `export async function onJoinChat() {
  const { id, name } = getSignedInUser()
  const room = await Room.getOrCreate('chat')
  Room.allow(room, { publish: true })
  const me = { identity: id, meta: { name } }
  return { room, me: await room.join(me) }
}`,
      lights: [starts, [5, 1.3, 1.7]],
    },
    signals: travel([fromServer(members.at), fromServer(messages[0].at, 0.3), fromBrowser(messages[1].at, 0.7)]),
  },
  {
    name: 'Documents',
    outcome: 'You and Mia write “Meet Friday at noon” together.',
    browser: {
      code: `import { onEdit } from './App.telefunc'

const { doc } = await onEdit('text')
const text = doc.getText('notes')
text.observe(() => show(text.toString()))
text.insert(text.length, 'noon')`,
      lights: [calls, [5, hour.from, hour.to], [4, day.from + TRAVEL, day.to + TRAVEL]],
    },
    server: {
      code: `export async function onEdit(name: string) {
  const room = await Room.getOrCreate('demo')
  const doc = await Doc.open({ room, name })
  Doc.allow(doc, { edit: true })
  return { doc }
}`,
      lights: [starts, [2, 1.3, 1.5], [4, 1.5, 1.7]],
    },
    signals: travel([
      ...every(0.3, hour.from, hour.to).map((at) => fromBrowser(at, 0.75)),
      ...every(0.3, day.from, day.to).map((at) => fromServer(at, 0.25)),
    ]),
  },
  {
    name: 'Streams',
    outcome: 'The answer appears word by word: “Search is now twice as fast.”',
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
    signals: travel(words.map(({ at }) => fromServer(at))),
  },
  {
    name: 'Channels',
    outcome: 'Ben and an AI are on a call, and can talk at the same time.',
    browser: {
      code: `import { onTalk } from './App.telefunc'

const channel = await onTalk()
record((data) => channel.sendBinary(data))
channel.listenBinary(play)`,
      lights: [
        calls,
        ...yours.map(({ from, to }): Light => [3, from, to]),
        ...answers.map(({ from, to }): Light => [4, from + TRAVEL, to + TRAVEL]),
      ],
    },
    server: {
      code: `export async function onTalk() {
  const channel = new Channel()
  channel.listenBinary(hear)
  speak((data) => channel.sendBinary(data))
  return channel.client
}`,
      lights: [
        starts,
        ...yours.map(({ from, to }): Light => [2, from + TRAVEL, to + TRAVEL]),
        ...answers.map(({ from, to }): Light => [3, from, to]),
      ],
    },
    signals: travel([
      ...yours.flatMap(({ from, to }) => every(0.25, from, to)).map((at) => fromBrowser(at, 0.25)),
      ...answers.flatMap(({ from, to }) => every(0.25, from, to)).map((at) => fromServer(at, 0.75)),
    ]),
  },
  {
    name: 'Files',
    outcome: 'The progress of beach.jpg goes up to 100%, then it’s saved.',
    browser: {
      code: `import * as api from './App.telefunc'

const name = await api.onUploadWithProgress(
  await pickFile(), showProgress
)
show(\`Saved \${name}\`)`,
      lights: [
        [2, CALL - 0.3, upload.to],
        [5, upload.saved + TRAVEL, upload.saved + 0.5],
      ],
    },
    server: {
      code: `export async function onUploadWithProgress(
  file: File, onProgress: (n: number) => void
) {
  await save(file, onProgress)
  return file.name
}`,
      lights: [starts, [3, upload.from, upload.to], [4, upload.saved - 0.2, upload.saved]],
    },
    signals: travel([
      ...every(0.3, upload.from, upload.to).map((at) => fromBrowser(at, 0.35)),
      ...[2.2, 3.1, 4].map((at) => fromServer(at, 0.75)),
      fromServer(upload.saved),
    ]),
  },
]
