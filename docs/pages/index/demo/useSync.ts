export { useSync }
export { YOU }
export { TEAMMATE }
export { LATENCY }

import { useRef, useState } from 'react'
import { sendSignal } from '../signal/signal'
import { wait } from './useTeammate'

const YOU = 0
const TEAMMATE = 1
/** How long a change takes to the other screen, in ms */
const LATENCY = 40

type Change<Value> = { person: number; value: Value; isDelivered: boolean }

/** The changes that two people make, in one order. A change reaches the other window with a signal. */
function useSync<Value>() {
  const windows = [useRef<HTMLDivElement>(null), useRef<HTMLDivElement>(null)]
  const [changes, setChanges] = useState<Change<Value>[]>([])

  const send = async (person: number, value: Value) => {
    const [from, to] = [windows[person].current, windows[1 - person].current]
    if (!from || !to) return
    const change = { person, value, isDelivered: false }
    setChanges((before) => [...before, change])
    sendSignal(from, to)
    await wait(LATENCY)
    setChanges((before) =>
      before.map((other) => {
        if (other !== change) return other
        return { ...change, isDelivered: true }
      }),
    )
  }

  /** What the person sees: their own changes, and the others' that have arrived */
  const getVisible = (person: number) => {
    const visible = changes.filter((change) => change.isDelivered || change.person === person)
    return visible.map(({ value }) => value)
  }

  return { windows, send, getVisible }
}
