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
import boardDarkPoster from './screencasts/board-dark.webp'
import boardDarkVideo from './screencasts/board-dark.mp4'
import boardLightPoster from './screencasts/board-light.webp'
import boardLightVideo from './screencasts/board-light.mp4'
import gameDarkPoster from './screencasts/game-dark.webp'
import gameDarkVideo from './screencasts/game-dark.mp4'
import gameLightPoster from './screencasts/game-light.webp'
import gameLightVideo from './screencasts/game-light.mp4'
import kanbanDarkPoster from './screencasts/kanban-dark.webp'
import kanbanDarkVideo from './screencasts/kanban-dark.mp4'
import kanbanLightPoster from './screencasts/kanban-light.webp'
import kanbanLightVideo from './screencasts/kanban-light.mp4'
import pairDarkPoster from './screencasts/pair-dark.webp'
import pairDarkVideo from './screencasts/pair-dark.mp4'
import pairLightPoster from './screencasts/pair-light.webp'
import pairLightVideo from './screencasts/pair-light.mp4'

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
  /** Two people use it, a few seconds in a loop */
  video: { light: string; dark: string }
  /** Its first frame */
  poster: { light: string; dark: string }
}

const demos = {
  whiteboard: {
    name: 'Whiteboard',
    href: '/demos/whiteboard',
    url: 'https://telefunc-whiteboard.nitedani.workers.dev/',
    hint: 'Press Share, and open the link in a second tab or on your phone.',
    picture: { light: boardLight, dark: boardDark },
    video: { light: boardLightVideo, dark: boardDarkVideo },
    poster: { light: boardLightPoster, dark: boardDarkPoster },
  },
  kanban: {
    name: 'Kanban board',
    href: '/demos/kanban',
    url: 'https://telefunc-kanban-board.nitedani.workers.dev/',
    hint: 'Press Share link, and open the link in a second tab or on your phone.',
    picture: { light: kanbanLight, dark: kanbanDark },
    video: { light: kanbanLightVideo, dark: kanbanDarkVideo },
    poster: { light: kanbanLightPoster, dark: kanbanDarkPoster },
  },
  drawingGame: {
    name: 'Drawing game',
    href: '/demos/drawing-game',
    url: 'https://telefunc-drawing-game.nitedani.workers.dev/',
    hint: 'Invite friends gives you a link. They can join in the middle of a round.',
    picture: { light: gameLight, dark: gameDark },
    video: { light: gameLightVideo, dark: gameDarkVideo },
    poster: { light: gameLightPoster, dark: gameDarkPoster },
  },
  pairProgramming: {
    name: 'Pair programming',
    href: '/demos/pair-programming',
    url: 'https://telefunc-pair-programming.nitedani.workers.dev/',
    hint: 'Press Invite, and open the link in a second tab or on your phone.',
    picture: { light: pairLight, dark: pairDark },
    video: { light: pairLightVideo, dark: pairDarkVideo },
    poster: { light: pairLightPoster, dark: pairDarkPoster },
  },
} satisfies Record<string, Demo>
