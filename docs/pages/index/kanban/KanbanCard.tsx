export { KanbanCard }

import React, { useEffect, useRef, useState } from 'react'
import './KanbanCard.css'

const columns = [
  {
    title: 'Backlog',
    cards: [
      { title: 'Dark mode for the editor', tag: 'design', owner: 'Ada' },
      { title: 'Invite people with a link', tag: 'sharing', owner: 'Ben' },
      { title: 'Search across boards', tag: 'search', owner: 'Mia' },
    ],
  },
  {
    title: 'In progress',
    cards: [
      { title: 'Ship the new home page', tag: 'website', owner: 'Ada', isMoving: true },
      { title: 'Keyboard shortcuts', tag: 'editor', owner: 'Tom' },
      { title: 'Export a board as CSV', tag: 'sharing', owner: 'Mia' },
    ],
  },
  {
    title: 'Done',
    cards: [
      { title: 'Cursors with names', tag: 'editor', owner: 'Ben' },
      { title: 'Comments on cards', tag: 'editor', owner: 'Tom' },
    ],
  },
]

/** Links to the Kanban demo. Two visitors move a card when it scrolls into view, and again on hover and focus. */
function KanbanCard() {
  const ref = useRef<HTMLAnchorElement>(null)
  const [run, setRun] = useState(0)
  const replay = () => setRun((before) => before + 1)

  useEffect(() => {
    if (!ref.current) return
    const observer = new IntersectionObserver(
      ([entry]) => {
        if (!entry.isIntersecting) return
        observer.disconnect()
        replay()
      },
      { threshold: 0.6 },
    )
    observer.observe(ref.current)
    return () => observer.disconnect()
  }, [])

  return (
    <a ref={ref} className="kanban-card" href="/demos/kanban" onPointerEnter={replay} onFocus={replay}>
      <div key={run} className="kanban-board" data-playing={run > 0} aria-hidden="true">
        {columns.map(({ title, cards }) => (
          <div key={title} className="kanban-column">
            <span className="kanban-column-title">{title}</span>
            {cards.map((card) => (
              <Card key={card.title} {...card} />
            ))}
          </div>
        ))}
        <Pointer name="Happy Otter" />
        <Pointer name="Clever Fox" />
      </div>
      <div className="kanban-caption">
        <span className="kanban-title">Open the Kanban board</span>
        <span>Two people in one tab, on real servers</span>
      </div>
    </a>
  )
}

function Card({ title, tag, owner, isMoving }: { title: string; tag: string; owner: string; isMoving?: boolean }) {
  return (
    <span className="kanban-item" data-moving={isMoving}>
      {title}
      <span className="kanban-item-meta">
        <span>{tag}</span>
        <span className="kanban-item-owner" data-owner={owner}>
          {owner[0]}
        </span>
      </span>
    </span>
  )
}

function Pointer({ name }: { name: string }) {
  return (
    <span className="kanban-pointer" data-name={name}>
      <svg viewBox="0 0 16 16" width="16" height="16">
        <path d="M2 1.5 13.5 7 8.3 8.6 6 13.8Z" />
      </svg>
      <span>{name}</span>
    </span>
  )
}
