export { DatabaseTabs }

import React, { useEffect, useState } from 'react'
import { Tabs } from '@gemstack/docpress'

const databases = 'docpress:choice:databases'
const orms = 'docpress:choice:orms'

function DatabaseTabs() {
  const [hidden, setHidden] = useState<string[]>([])

  useEffect(() => {
    const orm = localStorage.getItem(orms)
    if (localStorage.getItem(databases) === null && (orm === 'Drizzle' || orm === 'Kysely')) {
      select(databases, 'SQLite')
    }
    function update() {
      if (localStorage.getItem(databases) === 'Cloudflare D1') {
        setHidden(['Prisma'])
        if ((localStorage.getItem(orms) ?? 'Prisma') === 'Prisma') select(orms, 'Drizzle')
      } else {
        setHidden([])
      }
    }
    update()
    window.addEventListener('storage', update)
    return () => window.removeEventListener('storage', update)
  }, [])

  return (
    <>
      <Tabs choice="databases" />
      <Tabs choice="orms" hide={hidden} />
    </>
  )
}

function select(key: string, value: string) {
  localStorage.setItem(key, value)
  window.dispatchEvent(new StorageEvent('storage', { key }))
}
