export { Footer }

import React from 'react'

function Footer() {
  return (
    <>
      <p className="llms-txt">
        For AI agents: <a href="/llms.txt">llms.txt</a> lists all pages of these docs.
      </p>
      <footer>
        <span>Open source, MIT license</span>
        <nav aria-label="Project">
          <a href="/start">Docs</a>
          <a href="https://github.com/telefunc/telefunc">GitHub</a>
          <a href="https://discord.gg/VJKjMNMguV">Discord</a>
          <a href="https://github.com/telefunc/telefunc/blob/main/CHANGELOG.md">Changelog</a>
        </nav>
      </footer>
    </>
  )
}
