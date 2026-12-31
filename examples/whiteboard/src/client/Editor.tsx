export { Editor }

import '@excalidraw/excalidraw/index.css'
import { Excalidraw, MainMenu, getCommonBounds, restoreAppState, zoomToFitBounds } from '@excalidraw/excalidraw'
import type { ExcalidrawElement } from '@excalidraw/excalidraw/element/types'
import type { ExcalidrawImperativeAPI, ExcalidrawInitialDataState } from '@excalidraw/excalidraw/types'
import { useEffect, useState } from 'react'
import { collaborate } from './collaborate'
import { dragToDrawLines } from './dragToDrawLines'
import { Invite } from './Invite'
import { recall, remember } from './memory'
import { startNewBoard, type Session } from './useSession'
import { useTheme } from './useTheme'

const plusIcon = (
  <svg viewBox="0 0 20 20" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" aria-hidden>
    <path d="M10 4v12M4 10h12" />
  </svg>
)

function Editor({ session }: { session: Session }) {
  const [editor, setEditor] = useState<ExcalidrawImperativeAPI | null>(null)
  const theme = useTheme()

  useEffect(() => {
    if (editor) return collaborate(editor, session)
  }, [editor, session])
  useEffect(() => {
    if (editor) return dragToDrawLines(editor)
  }, [editor])
  useRememberView(editor, session)

  return (
    <>
      <Invite session={session} editor={editor} />
      <main className="drawing">
        <Excalidraw
          excalidrawAPI={setEditor}
          initialData={() => firstView(session)}
          theme={theme}
          name="Whiteboard"
          handleKeyboardGlobally
          aiEnabled={false}
          UIOptions={{
            canvasActions: { loadScene: false, saveToActiveFile: false, export: false, toggleTheme: false },
            tools: { image: false },
          }}
          validateEmbeddable={false}
          onLinkOpen={(element, event) => {
            if (!confirm(`Open ${element.link}?`)) event.preventDefault()
          }}
          onPointerUpdate={({ pointer, button, pointersMap }) => {
            const isPinch = pointersMap.size > 1
            if (!isPinch) session.me.updatePresence({ pointer, button })
          }}
        >
          <MainMenu>
            <MainMenu.DefaultItems.SearchMenu />
            <MainMenu.DefaultItems.SaveAsImage />
            <MainMenu.Item icon={plusIcon} onSelect={startNewBoard}>
              New board
            </MainMenu.Item>
            <MainMenu.DefaultItems.Help />
          </MainMenu>
        </Excalidraw>
      </main>
    </>
  )
}

/** Where you left this board, or its whole drawing on the first visit. */
function firstView({ boardId, doc }: Session): ExcalidrawInitialDataState {
  const elements = [...doc.getMap<ExcalidrawElement>('elements').values()]
  const saved = recall(`view:${boardId}`)
  if (saved) {
    const { width, ...appState } = JSON.parse(saved)
    if (width === innerWidth) return { elements, appState }
  }
  const visible = elements.filter((element) => element.isDeleted === false)
  if (visible.length === 0) return { elements }
  const appState = {
    ...restoreAppState(null, null),
    width: innerWidth,
    height: innerHeight - 56,
    offsetTop: 56,
    offsetLeft: 0,
  }
  const view = zoomToFitBounds({
    appState,
    bounds: getCommonBounds(visible),
    ...fit(innerWidth),
  })
  return { elements, appState: view.appState }
}

function fit(width: number) {
  let viewportZoomFactor = 0.8
  if (width <= 768) viewportZoomFactor = 0.97
  return { fitToViewport: true, viewportZoomFactor, maxZoom: 1.25 }
}

function useRememberView(editor: ExcalidrawImperativeAPI | null, { boardId }: Session): void {
  useEffect(() => {
    if (!editor) return
    let width = innerWidth
    const stopResizing = editor.onChange((elements, view) => {
      if (width === view.width) return
      width = view.width
      if (elements.length > 0 && !view.userToFollow) editor.scrollToContent(elements, fit(width))
    })
    const stopSaving = editor.onScrollChange((scrollX, scrollY, zoom) => {
      remember(`view:${boardId}`, JSON.stringify({ width, scrollX, scrollY, zoom }))
    })
    return () => {
      stopResizing()
      stopSaving()
    }
  }, [editor, boardId])
}
