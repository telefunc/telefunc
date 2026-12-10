export { Page }

import React, { useState, useEffect } from 'react'
import { createClient } from 'telefunc/client'
import type { Telefunctions } from './telefunctions'

const api = createClient<Telefunctions>()

function Page() {
  const [result, setResult] = useState('')
  const [hydrated, setHydrated] = useState(false)
  useEffect(() => setHydrated(true), [])
  return (
    <div className="max-w-3xl mx-auto px-8 py-10 space-y-4">
      <h1 className="text-2xl font-bold">RxJS with createClient()</h1>
      {hydrated && <span id="hydrated" />}
      <button
        id="test-client-obs"
        onClick={async () => {
          setResult('')
          const obs = await api.onClientObservable()
          const values: string[] = []
          obs.subscribe({
            next(v) {
              values.push(v)
            },
            complete() {
              setResult(JSON.stringify({ values, done: true }))
            },
          })
        }}
      >
        Observable from createClient()
      </button>
      <pre id="rxjs-result" className="mt-4 p-2 bg-gray-100 text-sm font-mono min-h-[2em]">
        {result}
      </pre>
    </div>
  )
}
