export { Closing }

import React, { useState } from 'react'
import { CopyPrompt } from '../../../components/CopyPrompt/CopyPrompt'
import './closing.css'

function Closing() {
  const [copies, setCopies] = useState(0)

  return (
    <section className="closing">
      <div className="closing-field" aria-hidden="true">
        <div className="closing-mark" />
        {copies > 0 && <div key={copies} className="closing-signal" />}
      </div>
      <h2>Use Telefunc.</h2>
      <div
        className="next"
        onClick={({ target }) => {
          if (target instanceof Element && target.closest('button')) setCopies(copies + 1)
        }}
      >
        <CopyPrompt />
        <a href="/start">
          Get started
          <svg viewBox="0 0 20 20" aria-hidden="true">
            <path d="M3 10h14m-6-6 6 6-6 6" />
          </svg>
        </a>
      </div>
    </section>
  )
}
