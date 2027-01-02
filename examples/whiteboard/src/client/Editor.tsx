export { Editor }

import '@excalidraw/excalidraw/index.css'
import { Excalidraw, MainMenu, getCommonBounds, restoreAppState, zoomToFitBounds } from '@excalidraw/excalidraw'
import type { ExcalidrawElement } from '@excalidraw/excalidraw/element/types'
import type { ExcalidrawImperativeAPI, ExcalidrawInitialDataState } from '@excalidraw/excalidraw/types'
import { type ReactNode, useEffect, useState } from 'react'
import { Pointers } from './Pointers'
import { dragToDrawLines } from './dragToDrawLines'
import { Invite } from './Invite'
import { recall, remember } from './memory'
import type { Session } from './useSession'
import { useTheme } from './useTheme'

function Editor({ session, connection }: { session: Session; connection: ReactNode }) {
  const [editor, setEditor] = useState<ExcalidrawImperativeAPI | null>(null)
  const theme = useTheme()

  // Excalidraw reports its first change once it shows the first view. What comes before is drawn at the top left.
  function open(api: ExcalidrawImperativeAPI) {
    const stop = api.onChange(async () => {
      stop()
      await document.fonts.ready
      setEditor(api)
    })
  }

  useEffect(() => {
    if (editor) return dragToDrawLines(editor)
  }, [editor])
  // Help normally focuses a link in its hidden header. Escape needs focus inside the dialog.
  useEffect(() => {
    return editor?.onChange((_, { openDialog }) => {
      if (openDialog?.name !== 'help') return
      requestAnimationFrame(() =>
        document.querySelector<HTMLElement>('.HelpDialog:not(:focus-within) .Modal__content')?.focus(),
      )
    })
  }, [editor])
  useRememberView(editor, session)

  return (
    <>
      <Invite session={session} editor={editor} connection={connection} />
      <main className="drawing" aria-busy={editor === null}>
        <Excalidraw
          excalidrawAPI={open}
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
            <MainMenu.DefaultItems.Help />
          </MainMenu>
        </Excalidraw>
        {editor && <Pointers editor={editor} session={session} />}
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
    ...fit(appState),
  })
  return { elements, appState: view.appState }
}

function fit({ width, height }: { width: number; height: number }) {
  let viewportZoomFactor = 0.8
  if (width <= 768) viewportZoomFactor = 0.97
  // On a phone held sideways, leave room for both toolbars.
  if (height < 500) viewportZoomFactor = Math.max(0.1, 1 - 136 / height)
  return { fitToViewport: true, viewportZoomFactor, maxZoom: 1.25 }
}

function useRememberView(editor: ExcalidrawImperativeAPI | null, { boardId }: Session): void {
  useEffect(() => {
    if (!editor) return
    let width = innerWidth
    const stopResizing = editor.onChange((elements, view) => {
      if (width === view.width) return
      width = view.width
      if (elements.length > 0 && !view.userToFollow) editor.scrollToContent(elements, fit(view))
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
