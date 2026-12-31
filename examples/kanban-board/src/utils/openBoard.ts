export { openBoard, newBoard, InvalidLink }

import { Abort } from 'telefunc/client'
import { api } from '../useBoard'
import { recall, remember } from './memory'

class InvalidLink extends Error {}

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/

/** Opens the board of the link, else the visitor's last one. Without one they get a new board. */
async function openBoard(): Promise<string> {
  const url = new URL(location.href)
  const linked = url.searchParams.get('board')
  if (linked && UUID.test(linked) === false) throw new InvalidLink()
  let boardId: string
  if (linked === null) boardId = await openLastBoard()
  else boardId = await api.openBoard(linked || undefined)
  remember('board', boardId)
  url.searchParams.set('board', boardId)
  history.replaceState(null, '', url)
  return boardId
}

/** A board is gone a day after its last visit, and a new one takes its place. */
async function openLastBoard(): Promise<string> {
  const last = recall('board')
  if (last === null || UUID.test(last) === false) return api.openBoard()
  try {
    return await api.openBoard(last)
  } catch (error) {
    if (error instanceof Abort) return api.openBoard()
    throw error
  }
}

function newBoard(): void {
  const url = new URL(location.href)
  url.searchParams.set('board', '')
  location.assign(url)
}
