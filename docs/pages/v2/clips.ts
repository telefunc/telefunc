export { clips }

import boardDarkVideo from './clips/board-dark.mp4'
import boardDarkImage from './clips/board-dark.webp'
import boardLightVideo from './clips/board-light.mp4'
import boardLightImage from './clips/board-light.webp'
import drawingDarkVideo from './clips/drawing-dark.mp4'
import drawingDarkImage from './clips/drawing-dark.webp'
import drawingLightVideo from './clips/drawing-light.mp4'
import drawingLightImage from './clips/drawing-light.webp'
import editorDarkVideo from './clips/editor-dark.mp4'
import editorDarkImage from './clips/editor-dark.webp'
import editorLightVideo from './clips/editor-light.mp4'
import editorLightImage from './clips/editor-light.webp'

const clips = {
  board: {
    light: { video: boardLightVideo, image: boardLightImage },
    dark: { video: boardDarkVideo, image: boardDarkImage },
  },
  drawing: {
    light: { video: drawingLightVideo, image: drawingLightImage },
    dark: { video: drawingDarkVideo, image: drawingDarkImage },
  },
  editor: {
    light: { video: editorLightVideo, image: editorLightImage },
    dark: { video: editorDarkVideo, image: editorDarkImage },
  },
}
