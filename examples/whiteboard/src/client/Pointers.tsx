export { Pointers }

import { getCommonBounds } from '@excalidraw/excalidraw'
import type { ExcalidrawImperativeAPI } from '@excalidraw/excalidraw/types'
import { useEffect, useState } from 'react'
import { collaborate } from './collaborate'
import type { Peers } from './glidePointers'
import type { Session } from './useSession'

type Props = { editor: ExcalidrawImperativeAPI; session: Session }

/** Excalidraw chooses its own colors for pointers and selections. Here each matches the person's face. */
function Pointers({ editor, session }: Props) {
  const [people, show] = useState<Peers>(new Map())
  useEffect(() => collaborate(editor, session, show), [editor, session])

  const { scrollX, scrollY, width, height, zoom } = editor.getAppState()
  const scale = zoom.value
  const selections = []
  const cursors = []
  for (const [id, person] of people) {
    const { pointer, color, name, selectedElementIds } = person
    if (selectedElementIds && Object.keys(selectedElementIds).length) {
      for (const element of editor.getSceneElements()) {
        if (selectedElementIds[element.id] !== true) continue
        const [left, top, right, bottom] = getCommonBounds([element])
        const style = {
          left: (scrollX + left) * scale,
          top: (scrollY + top) * scale,
          width: (right - left) * scale,
          height: (bottom - top) * scale,
          outlineColor: color,
        }
        selections.push(<div key={id + element.id} className="selection" style={style} />)
      }
    }
    if (pointer === undefined) continue
    const x = (pointer.x + scrollX) * scale
    const y = (pointer.y + scrollY) * scale
    const left = Math.max(0, Math.min(x, width - 16))
    const top = Math.max(0, Math.min(y, height - 16))
    const style = { color, transform: `translate(${left}px, ${top}px)` }
    cursors.push(
      <div key={id} className="cursor" style={style} data-down={person.button === 'down'}>
        <svg width="16" height="16" aria-hidden>
          <path d="M1 1l5.5 14 2-6 6-2z" fill="currentColor" stroke="white" strokeWidth="1.2" strokeLinejoin="round" />
        </svg>
        {left === x && top === y && <span style={{ background: color }}>{name}</span>}
      </div>,
    )
  }
  return (
    <div className="pointers" aria-hidden>
      {selections}
      {cursors}
    </div>
  )
}
