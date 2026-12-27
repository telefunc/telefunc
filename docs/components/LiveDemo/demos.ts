export { demos }
export type { Demo }

import boardDark from './pictures/board-dark.webp'
import boardLight from './pictures/board-light.webp'
import gameDark from './pictures/game-dark.webp'
import gameLight from './pictures/game-light.webp'
import kanbanDark from './pictures/kanban-dark.webp'
import kanbanLight from './pictures/kanban-light.webp'
import pairDark from './pictures/pair-dark.webp'
import pairLight from './pictures/pair-light.webp'

/** The apps under `examples/` that run online */
type Demo = {
  name: string
  /** Its page in the docs */
  href: string
  /** Allows framing, and takes a `theme` */
  url: string
  /** Under the running app */
  hint: string
  picture: { light: string; dark: string }
}

const demos = {
  whiteboard: {
    name: 'Whiteboard',
    href: '/demos/whiteboard',
    url: 'https://telefunc-whiteboard.nitedani.workers.dev/',
    hint: 'Press Share, and open the link in a second tab or on your phone.',
    picture: { light: boardLight, dark: boardDark },
  },
  kanban: {
    name: 'Kanban board',
    href: '/demos/kanban',
    url: 'https://telefunc-kanban-board.nitedani.workers.dev/',
    hint: 'Press Share link, and open the link in a second tab or on your phone.',
    picture: { light: kanbanLight, dark: kanbanDark },
  },
  drawingGame: {
    name: 'Drawing game',
    href: '/demos/drawing-game',
    url: 'https://telefunc-drawing-game.nitedani.workers.dev/',
    hint: 'Invite friends gives you a link. They can join in the middle of a round.',
    picture: { light: gameLight, dark: gameDark },
  },
  pairProgramming: {
    name: 'Pair programming',
    href: '/demos/pair-programming',
    url: 'https://telefunc-pair-programming.nitedani.workers.dev/',
    hint: 'Press Invite, and open the link in a second tab or on your phone.',
    picture: { light: pairLight, dark: pairDark },
  },
} satisfies Record<string, Demo>
