export { columns }
export { cards }
export { getBoard }
export { find }
export type { Board }
export type { Move }

const columns = ['To do', 'Doing', 'Done']

const cards = [
  {
    id: 'login',
    title: 'Fix login on Safari',
    tag: 'Bug',
    text: 'Safari asks for the password twice.\nThe fix goes out on Thursday.',
  },
  {
    id: 'pricing',
    title: 'Pricing page',
    tag: 'Website',
    text: 'Add the yearly plan, and shorten the questions.\nThe new page goes out on Thursday.',
  },
  {
    id: 'export',
    title: 'Export invoices',
    tag: 'Billing',
    text: 'One button that downloads all invoices of a year.\nIt goes out on Thursday.',
  },
  {
    id: 'search',
    title: 'Faster search',
    tag: 'App',
    text: 'Show the first results while people are still typing.\nIt goes out on Thursday.',
  },
  {
    id: 'notes',
    title: 'Release notes',
    tag: 'Docs',
    text: 'The new version goes out on Thursday.\nIt has faster search and invites by email.',
  },
  {
    id: 'invite',
    title: 'Invite by email',
    tag: 'App',
    text: 'Invite someone with only their email address.\nIt goes out on Thursday.',
  },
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
