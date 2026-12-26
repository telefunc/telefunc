export { Page }

import React from 'react'
import { CodeDemo } from './code/CodeDemo'
import { BoardDemo } from './demo/BoardDemo'
import { Features } from './features/Features'
import { Install } from './Install'
import { SignalField } from './signal/SignalField'
import { Stack } from './Stack'
import './landing.css'

function Page() {
  return (
    <div className="landing">
      <SignalField />
      <header className="hero">
        <h1>Build realtime apps with simple functions</h1>
        <p>Live data, shared documents and AI answers, in the app you already have.</p>
        <div className="actions">
          <a className="action action-main" href="/start">
            Get started
          </a>
          <a className="action" href="/demos/kanban">
            Open the live demo
          </a>
        </div>
      </header>
      <section className="stage">
        <BoardDemo />
        <p className="stage-hint">Drag a card. It moves on both screens.</p>
      </section>
      <section className="section">
        <h2>
          Everything stays in sync. <span>Use what your app needs.</span>
        </h2>
        <Features />
      </section>
      <section className="section">
        <h2>
          It’s just a function. <span>Write it on your server, import it in the browser, and call it.</span>
        </h2>
        <CodeDemo />
      </section>
      <section className="section">
        <h2>
          Works with your stack. <span>Keep your framework, your database and your hosting.</span>
        </h2>
        <Stack />
      </section>
      <section className="closing">
        <h2>Add it to your app</h2>
        <Install />
        <div className="actions">
          <a className="action action-main" href="/start">
            Get started
          </a>
          <a className="action" href="https://github.com/telefunc/telefunc">
            GitHub
          </a>
        </div>
      </section>
      <footer className="landing-footer">
        <span>Open source, MIT license</span>
        <nav aria-label="Project">
          <a href="/start">Docs</a>
          <a href="https://discord.gg/VJKjMNMguV">Discord</a>
          <a href="https://github.com/telefunc/telefunc/blob/main/CHANGELOG.md">Changelog</a>
        </nav>
      </footer>
    </div>
  )
}
