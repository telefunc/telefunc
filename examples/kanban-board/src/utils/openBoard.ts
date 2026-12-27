export { openBoard, newBoard }

import { api } from '../useBoard'

const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/

/** Opens the board of the link, else the visitor's last one. Without one, or if it was deleted, they get a new board. */
async function openBoard(): Promise<string> {
  const url = new URL(location.href)
  const wanted = url.searchParams.get('board') ?? recall() ?? ''
  const boardId = await api.openBoard(UUID.test(wanted) ? wanted : undefined)
  remember(boardId)
  url.searchParams.set('board', boardId)
  history.replaceState(null, '', url)
  return boardId
}

function newBoard(): void {
  remember('')
  const url = new URL(location.href)
  url.searchParams.delete('board')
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
