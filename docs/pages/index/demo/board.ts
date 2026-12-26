export { columns }
export { cards }
export { startBoard }
export { move }
export { find }
export type { Board }

const columns = ['To do', 'In progress', 'Done']

const cards = [
  { id: 'login', title: 'Fix login on Safari', tag: 'Bug' },
  { id: 'pricing', title: 'New pricing page', tag: 'Website' },
  { id: 'export', title: 'Export invoices', tag: 'Billing' },
  { id: 'search', title: 'Faster search', tag: 'App' },
  { id: 'notes', title: 'Release notes', tag: 'Docs' },
  { id: 'invite', title: 'Invite by email', tag: 'App' },
]

/** The ids of the cards in each column, from top to bottom */
type Board = string[][]

const startBoard: Board = [['login', 'pricing', 'export'], ['search', 'notes'], ['invite']]

function move(board: Board, id: string, column: number): Board {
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
