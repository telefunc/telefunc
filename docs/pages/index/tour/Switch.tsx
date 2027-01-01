export { Switch }

import React, { type CSSProperties, useEffect, useRef, useState } from 'react'

type Props = { names: string[]; current: number; progress: number; onSelect: (index: number) => void }

/** The names in one row. The light behind the current one slides to the next, and fills up as time passes. */
function Switch({ names, current, progress, onSelect }: Props) {
  const ref = useRef<HTMLDivElement>(null)
  const [light, setLight] = useState<CSSProperties>({ opacity: 0 })

  useEffect(() => {
    const row = ref.current
    const button = row?.querySelectorAll('button')[current]
    if (!row || !button) return
    const follow = () => {
      setLight({ width: button.offsetWidth, transform: `translateX(${button.offsetLeft}px)` })
      // On a phone, not all names fit. The one that someone reached with the keyboard stays in view.
      const { offsetLeft, offsetWidth } = row.querySelector<HTMLElement>(':focus-visible') ?? button
      row.scrollTo({ left: offsetLeft + (offsetWidth - row.clientWidth) / 2 })
    }
    const observer = new ResizeObserver(follow)
    observer.observe(row)
    observer.observe(button)
    return () => observer.disconnect()
  }, [current])

  return (
    <div ref={ref} className="tour-switch">
      <i style={light}>
        <i style={{ transform: `translateX(${100 * (progress - 1)}%)` }} />
      </i>
      {names.map((name, i) => (
        <button key={name} type="button" aria-pressed={i === current} onClick={() => onSelect(i)}>
          {name}
        </button>
      ))}
    </div>
  )
}
