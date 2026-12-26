export { examples }
export type { Example }
export type { LiveExample }
export type { DocumentExample }
export type { ChatExample }

import { TEAMMATE, YOU } from '../demo/useSync'
import type { Code } from './CodePanel'
import ChatBrowser from './samples/ChatBrowser.mdx'
import ChatServer from './samples/ChatServer.mdx'
import DocumentBrowser from './samples/DocumentBrowser.mdx'
import DocumentServer from './samples/DocumentServer.mdx'
import LiveBrowser from './samples/LiveBrowser.mdx'
import LiveServer from './samples/LiveServer.mdx'

type Page = { name: string; href: string; browser: Code; server: Code }
type DocumentExample = Page & { text: string }
type LiveExample = Page & {
  live: {
    rows: string[]
    /** What gets added by itself */
    script: string[]
  }
}
type ChatExample = Page & {
  chat: {
    opening: string
    /** The conversation that plays by itself */
    turns: { from: number; text: string }[]
    /** What the teammate answers to the visitor's own messages */
    replies: string[]
  }
}
type Example = LiveExample | DocumentExample | ChatExample

const examples: Example[] = [
  {
    name: 'Live data',
    href: '/live',
    browser: { file: 'Todos.tsx', Code: LiveBrowser },
    server: { file: 'todos.telefunc.ts', Code: LiveServer },
    live: {
      rows: ['Reply to Maria', 'Order new chairs', 'Send the invoice'],
      script: ['Book the train', 'Water the plants', 'Call the printer'],
    },
  },
  {
    name: 'Document',
    href: '/yjs',
    browser: { file: 'Notes.tsx', Code: DocumentBrowser },
    server: { file: 'notes.telefunc.ts', Code: DocumentServer },
    text: 'Team lunch on Friday, at noon.\nWe meet at the entrance.',
  },
  {
    name: 'Chat',
    href: '/room',
    browser: { file: 'Chat.tsx', Code: ChatBrowser },
    server: { file: 'chat.telefunc.ts', Code: ChatServer },
    chat: {
      opening: 'The pricing page is ready. Can you check it?',
      turns: [
        { from: YOU, text: 'Looks good! One price is missing.' },
        { from: TEAMMATE, text: 'Good catch. Fixed.' },
        { from: YOU, text: 'Then let’s publish it.' },
        { from: TEAMMATE, text: 'Done, it’s live.' },
      ],
      replies: ['Sounds good.', 'Thanks for telling me!', 'I’ll take care of it.'],
    },
  },
]
