export { Chat }

import React, { useEffect, useState, useSyncExternalStore } from 'react'
import { onGetChat, onGetMembersChat, onSignIn, onWatchChat, onWhoIsOnline, onGetChatMember } from './Chat.telefunc'
import { present } from '../../../checked'

type ChatRoom = Awaited<ReturnType<typeof onGetChat>>
type Me = Awaited<ReturnType<ChatRoom['join']>>
type Profile = Awaited<ReturnType<typeof onGetChatMember>>
type Presence = Parameters<Parameters<ChatRoom['onPresence']>[0]>[0]

/** A chat at `?chat=<id>&as=<name>`: join as a guest, join as a member, sign in, or watch unseen. */
function Chat() {
  const [joined, setJoined] = useState<{ chat: ChatRoom; me: Me; watching?: true } | null>(null)
  const [params, setParams] = useState<URLSearchParams | null>(null)
  useEffect(() => setParams(new URLSearchParams(location.search)), [])
  const chatId = params?.get('chat')
  if (!chatId) return null
  const name = present(params?.get('as'), "the URL's as")
  if (joined) return <ChatView {...joined} />
  const watch = async () => {
    const watched = await onWatchChat(chatId)
    setJoined({ ...watched, watching: true })
  }
  const joinAsGuest = async () => {
    const chat = await onGetChat(chatId)
    setJoined({ chat, me: await chat.join({ meta: { name } }) })
  }
  const joinAsMember = async () => {
    const chat = await onGetMembersChat(chatId)
    setJoined({ chat, me: await chat.join({ meta: { name } }) })
  }
  return (
    <div>
      <h2>Chat</h2>
      <button id="chat-join" onClick={joinAsGuest}>
        Join as a guest
      </button>
      <button id="chat-join-member" onClick={joinAsMember}>
        Join as a member
      </button>
      <button id="chat-sign-in" onClick={async () => setJoined(await onSignIn(chatId, name))}>
        Sign in
      </button>
      <button id="chat-watch" onClick={watch}>
        Watch
      </button>
    </div>
  )
}

/** A watcher is hidden, so it has no draft to share. */
function ChatView({ chat, me, watching }: { chat: ChatRoom; me: Me; watching?: true }) {
  const { participants, count, isConnected: isRoomConnected } = useSyncExternalStore(chat.onChange, chat.snapshot)
  const [typing, setTyping] = useState<Presence>([])
  const [draft, setDraft] = useState('')
  const [isConnected, setIsConnected] = useState(me.isConnected)
  const [activity, setActivity] = useState<string[]>([])
  const [online, setOnline] = useState<string[] | null>(null)
  const [profile, setProfile] = useState<Profile | null>(null)
  const log = (line: string) => setActivity((lines) => [...lines, line])
  useEffect(() => {
    const unlisten = [
      me.onDisconnect(() => setIsConnected(me.isConnected)),
      me.onReconnect(() => setIsConnected(me.isConnected)),
      chat.subscribe((text) => log(String(text))),
      chat.onPresence(setTyping),
      chat.onLeave((member) => log(`${member.meta.name} left`)),
      chat.onDisconnect(() => log(`The room dropped: ${chat.isConnected}, ${chat.snapshot().isConnected}`)),
      chat.onReconnect(() => log(`The room is back: ${chat.isConnected}, ${chat.snapshot().isConnected}`)),
    ]
    return () => unlisten.forEach((off) => off())
  }, [chat, me])
  const drafts = typing.filter(({ state }) => state.draft)
  const changeDraft = (text: string) => {
    setDraft(text)
    // A presence is at most 4 KiB: the others see the start of a long
    // draft, the message carries all of it.
    if (text === '') me.setPresence(null)
    else me.setPresence({ draft: text.slice(0, 100) })
  }
  return (
    <div>
      <h2>Chat</h2>
      <p id="chat-status">{connectionText(isConnected)}</p>
      <p id="chat-room-status">{connectionText(isRoomConnected)}</p>
      <button id="chat-rename" onClick={() => me.updateMeta({ name: `${me.meta.name}!` })}>
        {me.meta.name}
      </button>
      <p id="chat-count">{count} in the chat</p>
      <ul id="chat-members">
        {participants.map((member) => (
          <li key={member.id}>
            <MemberActivity chat={chat} id={member.id} name={member.meta.name} log={log} />
            <button type="button" onClick={async () => setProfile(await onGetChatMember(chat.id, member.id))}>
              {member.meta.name}
              {member.id === me.id && ' (you)'}
              {!member.isConnected && ' (reconnecting…)'}
            </button>
          </li>
        ))}
      </ul>
      {profile && <ProfileCard profile={profile} />}
      <button id="chat-who" onClick={async () => setOnline(await onWhoIsOnline(chat.id))}>
        Who's online
      </button>
      {online && <p id="chat-online">{online.join(', ')}</p>}
      <ul id="chat-activity">
        {activity.map((line, i) => (
          <li key={i}>{line}</li>
        ))}
      </ul>
      <ul id="chat-typing">
        {drafts.map((entry) => (
          <li key={entry.participant.id}>{draftLine(entry)}</li>
        ))}
      </ul>
      {!watching && (
        <form
          onSubmit={(event) => {
            event.preventDefault()
            void me.publish(draft)
            changeDraft('')
          }}
        >
          <input id="chat-draft" value={draft} onChange={(event) => changeDraft(event.target.value)} />
        </form>
      )}
    </div>
  )
}

/** Tells the chat's activity when a member's page drops and comes back. */
function MemberActivity({
  chat,
  id,
  name,
  log,
}: { chat: ChatRoom; id: string; name: string; log: (line: string) => void }) {
  useEffect(() => {
    const member = chat.getParticipant(id)
    if (!member) return
    const offDisconnect = member.onDisconnect(() => log(`${name} lost connection`))
    const offReconnect = member.onReconnect(() => log(`${name} is connected again`))
    return () => {
      offDisconnect()
      offReconnect()
    }
  }, [chat, id])
  return null
}

function draftLine({ participant, state }: Presence[number]) {
  const line = `${participant.meta.name}: ${state.draft}`
  if (participant.isConnected) return line
  return `${line} (reconnecting…)`
}

function ProfileCard({ profile: { chat, member } }: { profile: Profile }) {
  useSyncExternalStore(chat.onChange, chat.snapshot)
  if (!member) return null
  return <p id="chat-profile">{`${member.meta.name}: ${member.isConnected ? 'online' : 'reconnecting…'}`}</p>
}

function connectionText(connected: boolean): string {
  if (connected) return 'Connected'
  return 'Reconnecting…'
}
