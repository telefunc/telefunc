export { examples }
export type { Example }
export type { CallExample }
export type { ChatExample }

import { TEAMMATE, YOU } from '../demo/useSync'
import type { Code } from './CodePanel'
import ChatBrowser from './samples/ChatBrowser.mdx'
import ChatServer from './samples/ChatServer.mdx'
import FunctionBrowser from './samples/FunctionBrowser.mdx'
import FunctionServer from './samples/FunctionServer.mdx'
import LiveBrowser from './samples/LiveBrowser.mdx'
import LiveServer from './samples/LiveServer.mdx'

type Page = { name: string; href: string; browser: Code; server: Code }
type CallExample = Page & {
  call: {
    rows: string[]
    /** What gets added by itself. Others add to the database without this browser calling anything. */
    script: { text: string; isFromOthers?: boolean }[]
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
type Example = CallExample | ChatExample

const examples: Example[] = [
  {
    name: 'Call a function',
    href: '/start',
    browser: { file: 'Todos.tsx', Code: FunctionBrowser },
    server: { file: 'todos.telefunc.ts', Code: FunctionServer },
    call: {
      rows: ['Update the pricing page', 'Reply to Maria', 'Order new chairs'],
      script: [{ text: 'Send the invoice' }, { text: 'Book the train' }, { text: 'Call the printer' }],
    },
  },
  {
    name: 'Live data',
    href: '/live',
    browser: { file: 'Todos.tsx', Code: LiveBrowser },
    server: { file: 'todos.telefunc.ts', Code: LiveServer },
    call: {
      rows: ['Reply to Maria', 'Order new chairs', 'Send the invoice'],
      script: [
        { text: 'Book the train', isFromOthers: true },
        { text: 'Water the plants', isFromOthers: true },
        { text: 'Call the printer' },
        { text: 'Pay the rent', isFromOthers: true },
      ],
    },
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
