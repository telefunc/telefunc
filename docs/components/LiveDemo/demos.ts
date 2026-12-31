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
import boardDarkAv1 from './screencasts/board-dark.av1.mp4'
import boardDarkHevc from './screencasts/board-dark.hevc.mp4'
import boardLightPoster from './screencasts/board-light.webp'
import boardLightAv1 from './screencasts/board-light.av1.mp4'
import boardLightHevc from './screencasts/board-light.hevc.mp4'
import gameDarkPoster from './screencasts/game-dark.webp'
import gameDarkAv1 from './screencasts/game-dark.av1.mp4'
import gameDarkHevc from './screencasts/game-dark.hevc.mp4'
import gameLightPoster from './screencasts/game-light.webp'
import gameLightAv1 from './screencasts/game-light.av1.mp4'
import gameLightHevc from './screencasts/game-light.hevc.mp4'
import kanbanDarkPoster from './screencasts/kanban-dark.webp'
import kanbanDarkAv1 from './screencasts/kanban-dark.av1.mp4'
import kanbanDarkHevc from './screencasts/kanban-dark.hevc.mp4'
import kanbanLightPoster from './screencasts/kanban-light.webp'
import kanbanLightAv1 from './screencasts/kanban-light.av1.mp4'
import kanbanLightHevc from './screencasts/kanban-light.hevc.mp4'
import pairDarkPoster from './screencasts/pair-dark.webp'
import pairDarkAv1 from './screencasts/pair-dark.av1.mp4'
import pairDarkHevc from './screencasts/pair-dark.hevc.mp4'
import pairLightPoster from './screencasts/pair-light.webp'
import pairLightAv1 from './screencasts/pair-light.av1.mp4'
import pairLightHevc from './screencasts/pair-light.hevc.mp4'

type Video = { av1: string; hevc: string }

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
  video: { light: Video; dark: Video }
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
    video: {
      light: { av1: boardLightAv1, hevc: boardLightHevc },
      dark: { av1: boardDarkAv1, hevc: boardDarkHevc },
    },
    poster: { light: boardLightPoster, dark: boardDarkPoster },
  },
  kanban: {
    name: 'Kanban board',
    href: '/demos/kanban',
    url: 'https://telefunc-kanban-board.nitedani.workers.dev/',
    hint: 'Press Share, and open the link in a second tab or on your phone.',
    picture: { light: kanbanLight, dark: kanbanDark },
    video: {
      light: { av1: kanbanLightAv1, hevc: kanbanLightHevc },
      dark: { av1: kanbanDarkAv1, hevc: kanbanDarkHevc },
    },
    poster: { light: kanbanLightPoster, dark: kanbanDarkPoster },
  },
  drawingGame: {
    name: 'Drawing game',
    href: '/demos/drawing-game',
    url: 'https://telefunc-drawing-game.nitedani.workers.dev/',
    hint: 'Press Share to invite friends. They can join in the middle of a round.',
    picture: { light: gameLight, dark: gameDark },
    video: {
      light: { av1: gameLightAv1, hevc: gameLightHevc },
      dark: { av1: gameDarkAv1, hevc: gameDarkHevc },
    },
    poster: { light: gameLightPoster, dark: gameDarkPoster },
  },
  pairProgramming: {
    name: 'Pair programming',
    href: '/demos/pair-programming',
    url: 'https://telefunc-pair-programming.nitedani.workers.dev/',
    hint: 'Press Share, and open the link in a second tab or on your phone.',
    picture: { light: pairLight, dark: pairDark },
    video: {
      light: { av1: pairLightAv1, hevc: pairLightHevc },
      dark: { av1: pairDarkAv1, hevc: pairDarkHevc },
    },
    poster: { light: pairLightPoster, dark: pairDarkPoster },
  },
} satisfies Record<string, Demo>
