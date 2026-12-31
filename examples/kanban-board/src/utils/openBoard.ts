export { openBoard, newBoard, InvalidLink }

import { api } from '../useBoard'

class InvalidLink extends Error {}

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/

/** Opens the board of the link, else the visitor's last one. Without one they get a new board. */
async function openBoard(): Promise<string> {
  const url = new URL(location.href)
  const wanted = url.searchParams.get('board') ?? recall()
  if (wanted && UUID.test(wanted) === false) throw new InvalidLink()
  const boardId = await api.openBoard(wanted || undefined)
  remember(boardId)
  url.searchParams.set('board', boardId)
  history.replaceState(null, '', url)
  return boardId
}

function newBoard(): void {
  const url = new URL(location.href)
  url.searchParams.set('board', '')
  location.assign(url)
}

// A page around this one can keep it from storing anything.

function recall(): string | null {
  try {
    return localStorage.getItem('board')
  } catch {
    return null
  }
}

function remember(boardId: string): void {
  try {
    localStorage.setItem('board', boardId)
  } catch {}
}
