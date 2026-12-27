export { Editor }

import '@excalidraw/excalidraw/index.css'
import { Excalidraw, MainMenu } from '@excalidraw/excalidraw'
import type { ExcalidrawImperativeAPI, ExcalidrawInitialDataState } from '@excalidraw/excalidraw/types'
import { useEffect, useState } from 'react'
import { collaborate } from './collaborate'
import { dragToDrawLines } from './dragToDrawLines'
import { Invite } from './Invite'
import { recall, remember } from './memory'
import type { Session } from './useSession'
import { useTheme } from './useTheme'

const TOOLBAR_HEIGHT = 60
/** From the title of the starter board to its middle, with some space above it */
const TITLE_HEIGHT = 240
const OFFLINE = 'You’re offline. What you draw is sent when you’re back.'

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
  useOfflineToast(editor, session)
  useRememberView(editor, session)

  return (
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
      renderTopRightUI={() => <Invite session={session} />}
    >
      <MainMenu>
        <MainMenu.DefaultItems.SearchMenu />
        <MainMenu.DefaultItems.SaveAsImage />
        <MainMenu.Item icon={plusIcon} onSelect={startNewBoard}>
          New board
        </MainMenu.Item>
        <MainMenu.DefaultItems.Help />
        <MainMenu.Separator />
        <MainMenu.ItemLink icon={<img src="/telefunc.svg" alt="" />} href="https://telefunc.com">
          Made with Telefunc
        </MainMenu.ItemLink>
      </MainMenu>
    </Excalidraw>
  )
}

function startNewBoard(): void {
  remember('board', '')
  const url = new URL(location.href)
  url.searchParams.delete('board')
  location.assign(url)
}

/** Where you were on this board, else its middle, with a red pen as in the game there. */
function firstView({ boardId, doc }: Session): ExcalidrawInitialDataState {
  const elements = [...doc.getMap<never>('elements').values()]
  const saved = recall(`view:${boardId}`)
  if (saved) return { elements, appState: JSON.parse(saved) }
  // In a low window, the title stays below the toolbar
  const scrollY = Math.max((innerHeight + TOOLBAR_HEIGHT) / 2, TOOLBAR_HEIGHT + TITLE_HEIGHT)
  return { elements, appState: { scrollX: innerWidth / 2, scrollY, currentItemStrokeColor: '#e03131' } }
}

function useRememberView(editor: ExcalidrawImperativeAPI | null, { boardId }: Session): void {
  useEffect(() => {
    return editor?.onScrollChange((scrollX, scrollY, zoom) => {
      remember(`view:${boardId}`, JSON.stringify({ scrollX, scrollY, zoom }))
    })
  }, [editor, boardId])
}

function useOfflineToast(editor: ExcalidrawImperativeAPI | null, { me }: Session): void {
  useEffect(() => {
    return me.onChange(() => {
      if (me.isConnected) editor?.setToast(null)
      else editor?.setToast({ message: OFFLINE, duration: Infinity })
    })
  }, [editor, me])
}
