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
  call: { value: string; result: string; rows: string[] }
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
      value: 'Send the invoice',
      result: 'Todos in your database',
      rows: ['Update the pricing page', 'Reply to the new customer'],
    },
  },
  {
    name: 'Live data',
    href: '/live',
    browser: { file: 'Todos.tsx', Code: LiveBrowser },
    server: { file: 'todos.telefunc.ts', Code: LiveServer },
    call: {
      value: 'Book the meeting room',
      result: 'What everyone sees',
      rows: ['Reply to the new customer', 'Send the invoice'],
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
