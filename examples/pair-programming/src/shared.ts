// What a room's two documents hold: `doc` the code, which pages write, and `progress` the rest, which the server writes.
export { codeOf, runsOf, openedOf }
export type { Run, Opened }

import type * as Y from 'yjs'
import type { Report } from './checks'

type By = { id: string; name: string }

/** The last run of a problem. */
type Run = Report & { startedAt: number; by: By; code: string }

/** The problem the room is on, and who opened it. */
type Opened = { problemId: string; by: By }

function codeOf(doc: Y.Doc, problemId: string): Y.Text {
  return doc.getText(problemId)
}

function runsOf(doc: Y.Doc): Y.Map<Run> {
  return doc.getMap<Run>('runs')
}

function openedOf(doc: Y.Doc): Y.Map<Opened> {
  return doc.getMap<Opened>('opened')
}
