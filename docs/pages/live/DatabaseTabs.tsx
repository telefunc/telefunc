export { DatabaseTabs }

import React, { useEffect } from 'react'
import { Tabs } from '@gemstack/docpress'
import { databaseKey, ormKey, select } from '../../utils/select'

function DatabaseTabs() {
  useEffect(() => {
    // The Learn guides use SQLite with Drizzle and Kysely.
    const orm = localStorage.getItem(ormKey)
    if (localStorage.getItem(databaseKey) === null && (orm === 'Drizzle' || orm === 'Kysely')) {
      select(databaseKey, 'SQLite')
    }
  }, [])

  return (
    <>
      <Tabs choice="databases" />
      <Tabs choice="orms" />
    </>
  )
}
