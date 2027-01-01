export { Page }

import React from 'react'
import { CopyPrompt } from '../../components/CopyPrompt/CopyPrompt'
import { Comparison } from '../index/sections/Comparison'
import { Footer } from '../index/sections/Footer'
import { Stack } from '../index/sections/Stack'
import { Code } from './Code'
import { UseCases } from './UseCases'
import '../index/landing.css'
import './v2.css'

function Page() {
  return (
    <div className="landing v2">
      <header className="v2-title">
        <h1>Realtime Functions.</h1>
        <p>Defined on the server, live on every screen.</p>
        <a className="v2-start" href="/start">
          Get started
        </a>
      </header>
      <section>
        <h2>Use cases</h2>
        <UseCases />
        <p className="v2-more">The same functions also carry chat, streamed AI answers, voice and notifications.</p>
      </section>
      <section>
        <h2>Under the hood</h2>
        <p className="v2-lead">It’s just a function. Write it on your server, import it in the browser, and call it.</p>
        <Code />
      </section>
      <section>
        <h2>Works with your stack</h2>
        <p className="v2-lead">Keep your framework, your database and your hosting.</p>
        <Stack />
      </section>
      <section>
        <h2>How it compares</h2>
        <p className="v2-lead">Telefunc is a library: your server and your database stay yours.</p>
        <Comparison />
      </section>
      <section className="v2-end">
        <h2>Use Telefunc.</h2>
        <div className="next">
          <CopyPrompt />
          <a href="/start">Get started</a>
        </div>
      </section>
      <Footer />
      {/* DocPress looks for one on every page except `/` */}
      <span className="doc-page" hidden />
    </div>
  )
}
