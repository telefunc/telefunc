export { Page }

import React from 'react'
import { Bench } from './bench/Bench'
import FirstFunction from './FirstFunction.mdx'
import { KanbanCard } from './kanban/KanbanCard'
import { Playground } from './playground/Playground'
import { Stack } from './Stack'
import './landing.css'
import './sections.css'

function Page() {
  return (
    <div className="landing">
      <Hero />
      <Section
        title="Permissions are an if."
        lead="Anyone can call your functions, so you say who may. In plain TypeScript, at the top of the function."
      >
        <Bench />
      </Section>
      <Plumbing />
      <Together />
      <Choose />
      <Fit />
      <Start />
      <Footer />
    </div>
  )
}

function Hero() {
  return (
    <section className="hero">
      <div className="landing-container">
        <div className="hero-head split">
          <h1>Realtime apps from simple functions</h1>
          <div>
            <p>Write a function on your server. Call it from the browser. What it returns can stay in sync.</p>
            <div className="actions">
              <a className="action action-main" href="/start">
                Get started
              </a>
              <a className="action" href="/demos/kanban">
                Open the live demo
              </a>
            </div>
          </div>
        </div>
        <Playground />
      </div>
    </section>
  )
}

type SectionProps = { title: string; lead?: string; className?: string; children: React.ReactNode }

function Section({ title, lead, className = '', children }: SectionProps) {
  return (
    <section className={`landing-section ${className}`}>
      <div className="landing-container">
        <div className="landing-head">
          <h2>{title}</h2>
          {lead && <p>{lead}</p>}
        </div>
        {children}
      </div>
    </section>
  )
}

const plumbing = [
  {
    title: 'Types',
    text: 'Rename a field on the server, and your editor shows every place in the browser that reads it.',
  },
  { title: 'Validation', text: 'In production, arguments are checked against the types you already wrote.' },
  { title: 'Transport', text: 'HTTP, SSE or WebSocket: Telefunc picks the one each call needs.' },
  {
    title: 'Lost connections',
    text: 'When the train leaves the tunnel, rooms and live queries reconnect and catch up.',
  },
  { title: 'Slow readers', text: 'A fast server waits for a slow phone. Backpressure is built in.' },
  {
    title: 'Growing',
    text: 'Add Redis for more servers, or deploy to Cloudflare Workers. Your functions stay as they are.',
  },
]

function Plumbing() {
  return (
    <Section
      className="plumbing"
      title="You don’t write the plumbing."
      lead="The function is all of your code. Telefunc does the rest."
    >
      <dl>
        {plumbing.map(({ title, text }) => (
          <div key={title}>
            <dt>{title}</dt>
            <dd>{text}</dd>
          </div>
        ))}
      </dl>
    </Section>
  )
}

const boardFunctions = [
  { see: 'Cards that move for everyone', name: 'getTasks', returns: 'return db().select().from(tasks).live()' },
  { see: 'Cursors with names', name: 'joinBoard', returns: 'return { room, me }' },
  { see: 'Text you write together', name: 'openTask', returns: 'return doc' },
]

function Together() {
  return (
    <Section
      className="night"
      title="Small functions, whole app."
      lead="A Kanban board you share with whoever is there. Three functions keep it in sync, and this is what they return."
    >
      <KanbanCard />
      <dl className="board-functions">
        {boardFunctions.map(({ see, name, returns }) => (
          <div key={name}>
            <dt>{see}</dt>
            <dd>
              <span>{name}()</span>
              <code>{returns}</code>
            </dd>
          </div>
        ))}
      </dl>
    </Section>
  )
}

const choices = [
  { need: 'Rows in your database', answer: 'Live queries', href: '/live' },
  { need: 'Who’s here, and what they’re doing', answer: 'Rooms', href: '/room' },
  { need: 'Text that people write together', answer: 'Shared documents', href: '/yjs' },
  { need: 'An answer while it’s being written', answer: 'Streams', href: '/stream' },
  { need: 'Nothing, I just want to call my server', answer: 'Your first function', href: '/start' },
]

function Choose() {
  return (
    <Section title="What do you want to keep in sync?">
      <ul className="choices">
        {choices.map(({ need, answer, href }) => (
          <li key={href}>
            <a href={href}>
              <span className="choices-need">{need}</span>
              <span className="choices-answer">{answer}</span>
            </a>
          </li>
        ))}
      </ul>
    </Section>
  )
}

function Fit() {
  return (
    <Section
      title="It joins the app you have."
      lead="Telefunc is a library: add it to your framework and your server, and start with one function."
    >
      <Stack />
      <p className="fit-limit">
        <strong>When to pick something else.</strong> Telefunc is for a frontend and a backend that are built together.
        If other teams or companies build on your API, give them REST or GraphQL.{' '}
        <a href="/why-telefunc">How to decide</a>
      </p>
    </Section>
  )
}

function Start() {
  return (
    <section className="start">
      <div className="landing-container split">
        <div className="start-code server-code">
          <FirstFunction />
        </div>
        <div className="start-text">
          <h2>Start with one function.</h2>
          <div className="actions">
            <a className="action action-main" href="/start">
              Get started
            </a>
            <a className="action" href="/why-telefunc">
              Compare with what you use
            </a>
          </div>
        </div>
      </div>
    </section>
  )
}

function Footer() {
  return (
    <footer className="landing-footer">
      <div className="landing-container">
        <span>Telefunc is open source, under the MIT license.</span>
        <nav aria-label="Project">
          <a href="https://github.com/telefunc/telefunc">GitHub</a>
          <a href="https://discord.gg/VJKjMNMguV">Discord</a>
          <a href="https://github.com/telefunc/telefunc/blob/main/CHANGELOG.md">Changelog</a>
        </nav>
      </div>
    </footer>
  )
}
