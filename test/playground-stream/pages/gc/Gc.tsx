export { Gc }
export type { GcResult }

import React, { useEffect, useRef, useState } from 'react'
import { Subject, of } from 'rxjs'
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
} from './Gc.telefunc'
import { gcTracked } from '../../gc-tracked'

type GcResult = {
  ready: boolean
  /** How many values the page's GcRegistry waited on before the case ran. */
  baseline: number
  tracked: number
  /** Per value the case let go of: whether it was collected. */
  collected: boolean[]
  pageEvents: string[]
}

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
    // A Subject sends only to who subscribed, and the server's subscription reaches the page after the call does.
    while (!subject.observed) await new Promise((resolve) => setTimeout(resolve, 10))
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
  channel: async () => [await onGcChannel()],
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
}

function Gc() {
  const [result, setResult] = useState<GcResult | null>(null)
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])
  // Only `WeakRef`s outlive a case.
  const letGo = useRef<WeakRef<object>[]>([])
  const baseline = useRef(0)
  const pageEvents = useRef<string[]>([])

  const check = () =>
    setResult({
      ready: true,
      baseline: baseline.current,
      tracked: gcTracked(),
      collected: letGo.current.map((ref) => ref.deref() === undefined),
      pageEvents: [...pageEvents.current],
    })

  return (
    <div id={hydrated ? 'hydrated' : undefined}>
      <pre id="gc-result">{JSON.stringify(result)}</pre>
      {Object.entries(cases).map(([name, run]) => (
        <button
          key={name}
          id={`gc-${name}`}
          onClick={async () => {
            baseline.current = gcTracked()
            letGo.current = (await run((event) => pageEvents.current.push(event))).map((value) => new WeakRef(value))
            check()
          }}
        >
          {name}
        </button>
      ))}
      <button id="gc-check" onClick={check}>
        Check
      </button>
    </div>
  )
}
