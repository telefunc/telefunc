export { onGetChat, onGetMembersChat, onSignIn, onWatchChat, onWhoIsOnline, onGetChatMember }

import { Abort } from 'telefunc'
import { Room } from '@telefunc/room'
import { allowAll } from '../../allow-all'
import { cleanupState } from '../../cleanup-state'
import { forgetServerAction, onServerAction } from '../../server-actions'

async function onGetChat(chatId: string) {
  return allowAll(await getChat(chatId))
}

/** Each member's presence is the message it is typing. */
async function getChat(chatId: string) {
  return await Room.getOrCreate<Record<string, never>, { name: string }, unknown, { draft?: string }>(chatId)
}

/** A members-only chat: each join waits for the membership service to say the name is a member, then to welcome it. */
async function onGetMembersChat(chatId: string) {
  const chat = await getChat(chatId)
  Room.allow(chat, {
    join: async ({ meta }) => {
      if (!(await isMember(chatId, meta.name))) throw Abort(`${meta.name} is not a member`)
      return true
    },
    publish: true,
    meta: true,
    presence: true,
    onAfterJoin: ({ meta }) => untilServerAction(`chatWelcome_${chatId}_${meta.name}`),
  })
  return chat
}

/** The membership service, which answers once the test runs `chatMember_<chatId>_<name>`. */
async function isMember(chatId: string, name: string): Promise<boolean> {
  await untilServerAction(`chatMember_${chatId}_${name}`)
  return true
}

/** Settles once the test runs `key` with `runServerAction()`. */
function untilServerAction(key: string): Promise<void> {
  cleanupState[key] = 'asked'
  return new Promise((resolve) => onServerAction(key, resolve))
}

/** The server joins you under your account, shows you about to type until your page
 *  types, clears your draft once the test runs `chatClear_<chatId>_<name>`, and tells the
 *  chat when your page drops and comes back. */
async function onSignIn(chatId: string, name: string) {
  const chat = await onGetChat(chatId)
  const me = await chat.join({ meta: { name }, identity: name })
  me.setPresence({ draft: '…' })
  const clear = `chatClear_${chatId}_${name}`
  onServerAction(clear, () => me.setPresence(null))
  me.onLeave(() => forgetServerAction(clear))
  me.onDisconnect(() => void Room.publish(chatId, `${name} went away`))
  me.onReconnect(() => void Room.publish(chatId, `${name} is back`))
  return { chat, me }
}

/** Watch without being seen. */
async function onWatchChat(chatId: string) {
  const chat = await onGetChat(chatId)
  return { chat, me: await chat.join({ meta: { name: 'Viewer' }, hidden: true }) }
}

async function onWhoIsOnline(chatId: string) {
  const members = await Room.getParticipants(chatId)
  return members.map(({ meta, isConnected }) => `${meta.name}${isConnected ? '' : ' (away)'}`).sort()
}

async function onGetChatMember(chatId: string, memberId: string) {
  const chat = await onGetChat(chatId)
  return { chat, member: chat.getParticipant(memberId) }
}
