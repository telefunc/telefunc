export { examples }
export type { Example }

import AnswerBrowser from './samples/AnswerBrowser.mdx'
import AnswerServer from './samples/AnswerServer.mdx'
import ChannelBrowser from './samples/ChannelBrowser.mdx'
import ChannelServer from './samples/ChannelServer.mdx'
import DocumentBrowser from './samples/DocumentBrowser.mdx'
import DocumentServer from './samples/DocumentServer.mdx'
import FunctionBrowser from './samples/FunctionBrowser.mdx'
import FunctionServer from './samples/FunctionServer.mdx'
import LiveBrowser from './samples/LiveBrowser.mdx'
import LiveServer from './samples/LiveServer.mdx'
import RoomBrowser from './samples/RoomBrowser.mdx'
import RoomServer from './samples/RoomServer.mdx'

type Example = {
  name: string
  href: string
  browser: { file: string; Code: React.ComponentType }
  server: { file: string; Code: React.ComponentType }
  field: string
  value: string
  button: string
  result: string
  rows: string[]
  /** The new row, or what it shows over time */
  getRow: (value: string) => string | string[]
}

const examples: Example[] = [
  {
    name: 'Call a function',
    href: '/start',
    browser: { file: 'Todos.tsx', Code: FunctionBrowser },
    server: { file: 'todos.telefunc.ts', Code: FunctionServer },
    field: 'New todo',
    value: 'Send the invoice',
    button: 'Add',
    result: 'Todos in your database',
    rows: ['Update the pricing page', 'Reply to the new customer'],
    getRow: (value) => value,
  },
  {
    name: 'Live data',
    href: '/live',
    browser: { file: 'Todos.tsx', Code: LiveBrowser },
    server: { file: 'todos.telefunc.ts', Code: LiveServer },
    field: 'New todo',
    value: 'Book the meeting room',
    button: 'Add',
    result: 'What everyone sees',
    rows: ['Reply to the new customer', 'Send the invoice'],
    getRow: (value) => value,
  },
  {
    name: 'Presence',
    href: '/room',
    browser: { file: 'Team.tsx', Code: RoomBrowser },
    server: { file: 'room.telefunc.ts', Code: RoomServer },
    field: 'Name',
    value: 'You',
    button: 'Join',
    result: 'Who’s online',
    rows: ['Your teammate'],
    getRow: (value) => value,
  },
  {
    name: 'Shared documents',
    href: '/yjs',
    browser: { file: 'Editor.tsx', Code: DocumentBrowser },
    server: { file: 'doc.telefunc.ts', Code: DocumentServer },
    field: 'New line',
    value: 'I’ll tell the customers.',
    button: 'Write',
    result: 'The document on every screen',
    rows: ['The new version goes out on Friday.'],
    getRow: (value) => value,
  },
  {
    name: 'AI answers',
    href: '/stream',
    browser: { file: 'Chat.tsx', Code: AnswerBrowser },
    server: { file: 'ai.telefunc.ts', Code: AnswerServer },
    field: 'Question',
    value: 'What should we build first?',
    button: 'Ask',
    result: 'The answer, word by word',
    rows: [],
    getRow: () => {
      const words = 'The invoice export. Most customers asked for it.'.split(' ')
      return words.map((_, i) => words.slice(0, i + 1).join(' '))
    },
  },
  {
    name: 'Messages',
    href: '/channel',
    browser: { file: 'Chat.tsx', Code: ChannelBrowser },
    server: { file: 'chat.telefunc.ts', Code: ChannelServer },
    field: 'Message',
    value: 'Hello',
    button: 'Send',
    result: 'What the server sends back',
    rows: [],
    getRow: (value) => `Got “${value}”`,
  },
]
