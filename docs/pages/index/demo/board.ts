export { columns }
export { cards }
export { getBoard }
export { find }
export type { Board }
export type { Move }

const columns = ['To do', 'Doing', 'Done']

const cards = [
  { id: 'login', title: 'Fix login on Safari', tag: 'Bug' },
  { id: 'pricing', title: 'Pricing page', tag: 'Website' },
  { id: 'export', title: 'Export invoices', tag: 'Billing' },
  { id: 'search', title: 'Faster search', tag: 'App' },
  { id: 'notes', title: 'Release notes', tag: 'Docs' },
  { id: 'invite', title: 'Invite by email', tag: 'App' },
]

/** The ids of the cards in each column, from top to bottom */
type Board = string[][]
type Move = { id: string; column: number }

const startBoard: Board = [['login', 'pricing', 'export'], ['search', 'notes'], ['invite']]

function getBoard(moves: Move[]): Board {
  return moves.reduce(applyMove, startBoard)
}

function applyMove(board: Board, { id, column }: Move): Board {
  return board.map((ids, i) => {
    const others = ids.filter((other) => other !== id)
    if (i !== column) return others
    return [id, ...others]
  })
}

function find(board: Board, id: string) {
  const column = board.findIndex((ids) => ids.includes(id))
  return { column, row: board[column].indexOf(id) }
}
