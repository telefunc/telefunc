export { Check, File, Microphone, Spark, Speaker }

import React, { type ReactNode } from 'react'

function Icon({ children, size = 18 }: { children: ReactNode; size?: number }) {
  return (
    <svg
      viewBox="0 0 18 18"
      width={size}
      height={size}
      fill="none"
      stroke="currentColor"
      strokeWidth="1.5"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      {children}
    </svg>
  )
}

function Check({ isDone }: { isDone: boolean }) {
  return (
    <span className="tour-check" data-done={isDone}>
      {isDone && (
        <Icon>
          <path d="M5 9.4 7.8 12 13 6.4" strokeWidth="2" />
        </Icon>
      )}
    </span>
  )
}

function File() {
  return (
    <Icon>
      <path d="M4 2.5h6l4 4v9H4zM10 2.5v4h4" />
    </Icon>
  )
}

function Microphone() {
  return (
    <Icon size={16}>
      <rect x="6.5" y="1.8" width="5" height="8.6" rx="2.5" fill="currentColor" />
      <path d="M3.8 8.6a5.2 5.2 0 0 0 10.4 0M9 13.8v2.4" />
    </Icon>
  )
}

function Speaker() {
  return (
    <Icon size={16}>
      <path d="M2.5 7v4h2.6L9 14.2V3.8L5.1 7z" fill="currentColor" />
      <path d="M11.8 6.6a3.4 3.4 0 0 1 0 4.8M14 4.4a6.5 6.5 0 0 1 0 9.2" />
    </Icon>
  )
}

/** What an AI says */
function Spark() {
  return (
    <Icon size={16}>
      <path
        d="M9 2c.6 4.2 2.8 6.4 7 7-4.2.6-6.4 2.8-7 7-.6-4.2-2.8-6.4-7-7 4.2-.6 6.4-2.8 7-7z"
        fill="currentColor"
        stroke="none"
      />
    </Icon>
  )
}
