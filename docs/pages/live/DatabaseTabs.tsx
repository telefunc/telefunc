export { DatabaseTabs }

import React, { useEffect } from 'react'
import { Tabs } from '@gemstack/docpress'
import { databaseKey, ormKey, select } from '../../utils/select'

function DatabaseTabs() {
  useEffect(() => {
    if (localStorage.getItem(databaseKey) !== null) return
    // The Learn guides use SQLite with Drizzle and Kysely.
    const orm = localStorage.getItem(ormKey)
    if (orm === 'Drizzle' || orm === 'Kysely') select(databaseKey, 'SQLite')
    else select(databaseKey, 'Postgres')
  }, [])

  return (
    <>
      <Tabs choice="databases" />
      <Tabs choice="orms" />
    </>
  )
}
