export { Gc }
export type { GcResult, GcTicks }

import React, { useEffect, useRef, useState } from 'react'
import { Subject, filter, interval, of } from 'rxjs'
import { withContext } from 'telefunc/client'
import {
  onGcStreamArg,
  onGcFileArg,
  onGcBlobArg,
  onGcFunctionArg,
  onGcSubjectArg,
  onGcObservableArg,
  onGcIgnoredStreamArg,
  onGcIgnoredFileArg,
  onGcIgnoredBlobArg,
  onGcGenerator,
  onGcStream,
  onGcChannel,
  onGcBroadcast,
  onGcFunction,
  onGcFileDownload,
  onGcBlobDownload,
  onGcPendingPromise,
  onGcPromise,
  onGcFile,
  onGcBlob,
  onGcSubject,
  onGcObservable,
  onGcSignalStreamArg,
  onGcSignalStreamArgBlob,
  onGcListened,
} from './Gc.telefunc'
import { gcTracked } from '../../gc-tracked'

type GcResult = {
  /** How many values the page's GcRegistry waited on before the first case ran. */
  baseline: number
  tracked: number
  /** The cases that ran. `collected`: per value the case let go of, whether it was collected. */
  cases: Record<string, { collected: boolean[]; pageEvents: string[] }>
}

/** How many values each listener of a page that only listens got. */
type GcTicks = { channel: number; observable: number }

/** The page's, as an app keeps one to cancel what it started: never aborted. Made at its first use: Cloudflare refuses
 *  one in a module's global scope, which the page's server rendering evaluates. */
let pageCalls: AbortController | undefined
const pageSignal = () => (pageCalls ??= new AbortController()).signal

/** Each case makes its call, uses what it gave or got as an app would, never closes it, and returns what it let go of. */
const cases: Record<string, (fired: (event: string) => void) => Promise<object[]>> = {
  'stream-arg': async () => {
    const stream = new Blob(['chunk']).stream()
    await onGcStreamArg(stream)
    return [stream]
  },
  'file-arg': async () => {
    const file = new File(['file'], 'gc.txt')
    await onGcFileArg(file)
    return [file]
  },
  'blob-arg': async () => {
    const blob = new Blob(['blob'])
    await onGcBlobArg(blob)
    return [blob]
  },
  'function-arg': async () => {
    const fn = async () => {}
    await onGcFunctionArg(fn)
    return [fn]
  },
  'subject-arg': async () => {
    const subject = new Subject<string>()
    const received = onGcSubjectArg(subject)
    // A Subject sends only to who subscribed, and the server's subscription reaches the page after the call does, if
    // the call doesn't fail first.
    let failed = false
    received.catch(() => {
      failed = true
    })
    while (!subject.observed && !failed) await new Promise((resolve) => setTimeout(resolve, 10))
    subject.next('value')
    await received
    return [subject]
  },
  'observable-arg': async () => {
    const observable = of('value')
    await onGcObservableArg(observable)
    return [observable]
  },
  'ignored-stream-arg': async (fired) => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('chunk'))
      },
      cancel() {
        fired('cancel')
      },
    })
    await onGcIgnoredStreamArg(stream)
    return [stream]
  },
  'ignored-file-arg': async () => {
    const file = new File(['file'], 'gc.txt')
    await onGcIgnoredFileArg(file)
    return [file]
  },
  'ignored-blob-arg': async () => {
    const blob = new Blob(['blob'])
    await onGcIgnoredBlobArg(blob)
    return [blob]
  },
  generator: async () => {
    const generator = await onGcGenerator()
    await generator.next()
    return [generator]
  },
  stream: async () => {
    const stream = await onGcStream()
    const reader = stream.getReader()
    await reader.read()
    reader.releaseLock()
    return [stream]
  },
  channel: async () => {
    const channel = await onGcChannel()
    channel.onClose(() => {})
    return [channel]
  },
  broadcast: async () => [await onGcBroadcast()],
  function: async () => {
    const fn = await onGcFunction()
    await fn()
    return [fn]
  },
  'file-download': async () => [await onGcFileDownload()],
  'blob-download': async () => [await onGcBlobDownload()],
  'pending-promise': async () => {
    const result = await onGcPendingPromise()
    return [result, result.promise]
  },
  promise: async () => {
    const result = await onGcPromise()
    await result.promise
    return [result, result.promise]
  },
  file: async () => [await onGcFile()],
  blob: async () => [await onGcBlob()],
  subject: async () => [await onGcSubject()],
  observable: async () => [await onGcObservable()],
  'signal-stream-arg': async () => {
    const stream = new Blob(['chunk']).stream()
    await withContext(onGcSignalStreamArg, { signal: pageSignal() })(stream)
    return [stream]
  },
  'signal-stream-arg-blob': async () => {
    const stream = new Blob(['chunk']).stream()
    const blob = await withContext(onGcSignalStreamArgBlob, { signal: pageSignal() })(stream)
    return [stream, blob]
  },
}

/** Listens to what the call returned and keeps nothing of it: not even what removes the listeners, but weakly. Returns
 *  what removes each, and gives back its handle: used, it holds nothing open. */
async function listen(onTick: (value: keyof GcTicks) => void): Promise<(() => unknown)[]> {
  const { channel, observable } = await onGcListened(interval(100))
  const unlisten = new WeakRef(channel.listen(() => onTick('channel')))
  const subscription = new WeakRef(observable.pipe(filter(() => true)).subscribe(() => onTick('observable')))
  return [
    () => {
      const handle = unlisten.deref()
      handle?.()
      return handle
    },
    () => {
      const handle = subscription.deref()
      handle?.unsubscribe()
      return handle
    },
  ]
}

function Gc() {
  const [result, setResult] = useState<GcResult | null>(null)
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])
  /** The cases that ran. Only `WeakRef`s outlive a case. */
  const ran = useRef<Record<string, { letGo: WeakRef<object>[]; pageEvents: string[] }>>({})
  const baseline = useRef<number | null>(null)

  const [ticks, setTicks] = useState<GcTicks>({ channel: 0, observable: 0 })
  const stopListening = useRef<(() => unknown)[]>([])
  const usedHandles = useRef<unknown[]>([])

  const check = () =>
    setResult({
      baseline: baseline.current ?? 0,
      tracked: gcTracked(),
      cases: Object.fromEntries(
        Object.entries(ran.current).map(([name, { letGo, pageEvents }]) => [
          name,
          { collected: letGo.map((ref) => ref.deref() === undefined), pageEvents: [...pageEvents] },
        ]),
      ),
    })

  return (
    <div id={hydrated ? 'hydrated' : undefined}>
      <pre id="gc-result">{JSON.stringify(result)}</pre>
      {Object.entries(cases).map(([name, run]) => (
        <button
          key={name}
          id={`gc-${name}`}
          onClick={async () => {
            baseline.current ??= gcTracked()
            const pageEvents: string[] = []
            const letGo = (await run((event) => pageEvents.push(event))).map((value) => new WeakRef(value))
            ran.current[name] = { letGo, pageEvents }
            check()
          }}
        >
          {name}
        </button>
      ))}
      <button id="gc-check" onClick={check}>
        Check
      </button>
      <pre id="gc-ticks">{JSON.stringify(ticks)}</pre>
      <button
        id="gc-listen"
        onClick={async () => {
          stopListening.current = await listen((value) => setTicks((prev) => ({ ...prev, [value]: prev[value] + 1 })))
        }}
      >
        Listen
      </button>
      <button
        id="gc-stop-listening"
        onClick={() => {
          usedHandles.current = stopListening.current.map((stop) => stop())
        }}
      >
        Stop listening
      </button>
    </div>
  )
}
