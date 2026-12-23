export { Hello }

import React, { useState, useEffect } from 'react'
import { onLoad, onStream, onUpload, onCallback } from './Hello.telefunc'

function Hello() {
  const [msg, setMsg] = useState<string | null>(null)
  const [result, setResult] = useState<unknown>(null)
  useEffect(() => {
    ;(async () => {
      const { message } = await onLoad({ name: 'Eva' })
      setMsg(message)
    })()
  }, [])
  return (
    <>
      <p>{!msg ? <>Loading...</> : <>{msg}</>}</p>
      <button type="button" onClick={async () => setResult(await readStream())}>
        Read stream
      </button>
      <button type="button" onClick={async () => setResult(await upload())}>
        Upload
      </button>
      <button type="button" onClick={async () => setResult(await callBack())}>
        Call back
      </button>
      <output>{JSON.stringify(result)}</output>
    </>
  )
}

async function readStream() {
  const chunks: string[] = []
  for await (const chunk of onStream()) chunks.push(chunk)
  return chunks
}

async function upload() {
  return await onUpload(new File(['A'], 'a.txt'), () => {}, new File(['B'], 'b.txt'))
}

async function callBack() {
  const callback = await onCallback()
  return await callback()
}
