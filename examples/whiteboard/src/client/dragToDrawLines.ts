export { dragToDrawLines }

import { CaptureUpdateAction } from '@excalidraw/excalidraw'
import type { ExcalidrawImperativeAPI } from '@excalidraw/excalidraw/types'

/** A click with the arrow or line tool starts one that follows the pointer until Escape is pressed. Here, only a drag
 *  draws one. */
function dragToDrawLines(editor: ExcalidrawImperativeAPI): () => void {
  return editor.onChange((elements, { multiElement }) => {
    if (!multiElement) return
    editor.updateScene({
      elements: elements.filter(({ id }) => id !== multiElement.id),
      appState: { multiElement: null, newElement: null },
      captureUpdate: CaptureUpdateAction.NEVER,
    })
  })
}
