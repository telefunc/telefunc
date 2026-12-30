export { LiveDemo }

import React, { useEffect, useState } from 'react'
import { DemoPicture } from './DemoPicture'
import { demos } from './demos'
import './LiveDemo.css'

type Props = {
  demo: keyof typeof demos
  /** What the visitor does first, such as "Draw on it". With it, the demo starts on a click. */
  action?: string
}

/** A deployed demo in a window */
function LiveDemo({ demo: key, action }: Props) {
  const demo = demos[key]
  const [isStarted, setIsStarted] = useState(!action)
  return (
    <figure className="live-demo">
      <div className="live-demo-window">
        <div className="live-demo-bar">
          {action && <span>{demo.name}</span>}
          {!action && <DemoTabs current={demo.href} />}
          <a className="live-demo-open" href={demo.url} target="_blank" rel="noopener">
            Open your own<span> in a new tab</span>
          </a>
        </div>
        <div className="live-demo-screen">
          {action && <DemoPicture demo={demo} />}
          {isStarted && <Screen name={demo.name} url={demo.url} />}
          {!isStarted && (
            <button type="button" className="live-demo-start" onClick={() => setIsStarted(true)}>
              <span>{action}</span>
            </button>
          )}
        </div>
      </div>
      <figcaption>{demo.hint}</figcaption>
    </figure>
  )
}

/** The demos' pages have no left navigation */
function DemoTabs({ current }: { current: string }) {
  return (
    <nav className="live-demo-tabs" aria-label="Demos">
      {Object.values(demos).map(({ name, href }) => (
        <a key={href} href={href} aria-current={href === current && 'page'}>
          {name}
        </a>
      ))}
    </nav>
  )
}

function Screen({ name, url }: { name: string; url: string }) {
  const src = useThemedUrl(url)
  const [loadedSrc, setLoadedSrc] = useState<string | null>(null)
  const isLoaded = src !== null && src === loadedSrc
  return (
    <div className="live-demo-app" data-loaded={isLoaded}>
      {src && <iframe src={src} title={name} allow="clipboard-write" onLoad={() => setLoadedSrc(src)} />}
      <span className="live-demo-loading" aria-hidden="true">
        Opening {name}…
      </span>
    </div>
  )
}

/** The demo's URL with the page's theme, which is only known in the browser */
function useThemedUrl(url: string) {
  const [src, setSrc] = useState<string | null>(null)
  useEffect(() => {
    const root = document.documentElement
    const update = () => {
      const themed = new URL(url)
      themed.searchParams.set('theme', 'light')
      if (root.classList.contains('dark')) themed.searchParams.set('theme', 'dark')
      setSrc(themed.href)
    }
    update()
    const observer = new MutationObserver(update)
    observer.observe(root, { attributeFilter: ['class'] })
    return () => observer.disconnect()
  }, [url])
  return src
}
