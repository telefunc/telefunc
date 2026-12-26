export { ChatDemo }

import React, { useEffect, useRef, useState } from 'react'
import { LATENCY, TEAMMATE, YOU, useSync } from '../demo/useSync'
import { wait } from '../demo/useTeammate'
import { useActive } from '../useActive'
import { CodePanel } from './CodePanel'
import type { ChatExample } from './examples'

type Message = { id: number; from: number; text: string }

/** A conversation, as each side sees it. It plays by itself until the visitor writes. */
function ChatDemo({ example }: { example: ChatExample }) {
  const { chat } = example
  const ref = useRef<HTMLDivElement>(null)
  const isActive = useActive(ref)
  const opening = { id: 0, from: TEAMMATE, text: chat.opening }
  const { windows, send, getVisible } = useSync<Message>()
  const [yourDraft, setYourDraft] = useState('')
  const [otherDraft, setOtherDraft] = useState('')
  const [isTyping, setIsTyping] = useState({ you: false, other: false })
  const [isYourTurn, setIsYourTurn] = useState(false)
  const isReplying = useRef(false)
  const sentCount = useRef(0)
  const playedCount = useRef(0)
  const replyCount = useRef(0)

  // Each side sees that the other types, as late as it sees a message
  const isYouTyping = yourDraft !== ''
  const isOtherTyping = otherDraft !== ''
  useEffect(() => {
    const timer = setTimeout(setIsTyping, LATENCY, { you: isYouTyping, other: isOtherTyping })
    return () => clearTimeout(timer)
  }, [isYouTyping, isOtherTyping])

  const post = (from: number, text: string) => {
    sentCount.current++
    send(from, { id: sentCount.current, from, text })
  }

  /** Types the text letter by letter, and sends it unless the visitor takes over */
  const write = async (from: number, text: string, signal: AbortSignal) => {
    const setDraft = [setYourDraft, setOtherDraft][from]
    for (let length = 1; length <= text.length; length++) {
      setDraft(text.slice(0, length))
      await wait(55)
      if (signal.aborted) return
    }
    await wait(600)
    if (signal.aborted) return
    setDraft('')
    post(from, text)
    playedCount.current++
  }

  const play = async (signal: AbortSignal) => {
    await wait(1200)
    while (!signal.aborted && playedCount.current < chat.turns.length) {
      const { from, text } = chat.turns[playedCount.current]
      await write(from, text, signal)
      await wait(2000)
    }
  }

  useEffect(() => {
    if (!isActive || isYourTurn) return
    const events = new AbortController()
    play(events.signal)
    return () => events.abort()
  }, [isActive, isYourTurn])

  const takeOver = () => {
    if (isYourTurn) return
    setIsYourTurn(true)
    setYourDraft('')
    setOtherDraft('')
  }

  const submit = async (event: React.FormEvent) => {
    event.preventDefault()
    const text = yourDraft.trim()
    if (!isYourTurn || !text) return
    setYourDraft('')
    post(YOU, text)
    if (isReplying.current) return
    isReplying.current = true
    await wait(350)
    const reply = chat.replies[replyCount.current % chat.replies.length]
    replyCount.current++
    await write(TEAMMATE, reply, new AbortController().signal)
    isReplying.current = false
  }

  return (
    <div ref={ref} className="code-demo">
      <CodePanel ref={windows[YOU]} title="In the browser" code={example.browser}>
        <ChatLabel label="Your screen" />
        <Messages person={YOU} messages={[opening, ...getVisible(YOU)]} isTyping={isTyping.other} isAnnounced />
        <form className="code-try" onSubmit={submit}>
          <input
            aria-label="Message"
            value={yourDraft}
            maxLength={80}
            autoComplete="off"
            placeholder="Write a message"
            onFocus={takeOver}
            onChange={(event) => setYourDraft(event.target.value)}
          />
          <button type="submit">Send</button>
        </form>
      </CodePanel>
      <CodePanel ref={windows[TEAMMATE]} title="On your server" code={example.server}>
        <ChatLabel label="Your teammate’s screen" />
        <Messages person={TEAMMATE} messages={[opening, ...getVisible(TEAMMATE)]} isTyping={isTyping.you} />
        <p className="chat-draft" data-empty={otherDraft === ''} aria-hidden="true">
          {otherDraft || 'Write a message'}
        </p>
      </CodePanel>
    </div>
  )
}

function ChatLabel({ label }: { label: string }) {
  return (
    <p className="code-label chat-label">
      {label} <span className="chat-online">2 online</span>
    </p>
  )
}

type MessagesProps = { person: number; messages: Message[]; isTyping: boolean; isAnnounced?: boolean }

function Messages({ person, messages, isTyping, isAnnounced }: MessagesProps) {
  return (
    <div className="chat">
      <ul className="chat-messages" role="log" aria-live={getLive(isAnnounced)}>
        {messages.map(({ id, from, text }) => (
          <li key={id} data-own={from === person} data-new={id > 0}>
            <p>{text}</p>
          </li>
        ))}
      </ul>
      <span className="chat-typing" data-visible={isTyping} aria-hidden="true">
        <i />
        <i />
        <i />
      </span>
    </div>
  )
}

/** Only one side is read out, since both say the same */
function getLive(isAnnounced = false) {
  if (isAnnounced) return 'polite'
  return 'off'
}
