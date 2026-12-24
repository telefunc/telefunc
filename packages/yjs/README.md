# `@telefunc/yjs`

Yjs support for Telefunc — return native `Y.Doc` and `Awareness` instances from telefunctions and sync them across browsers and servers.

## Install

```sh
npm install @telefunc/yjs @telefunc/room yjs y-protocols
```

The Telefunc bundler plugin (Vite, webpack, Next.js; client-only for Babel) detects `@telefunc/yjs` in your dependencies and registers it automatically. On each side the plugin doesn't compile (for example a NestJS server), add the corresponding import: `import '@telefunc/yjs/server'` in your server entry and `import '@telefunc/yjs/client'` in your client entry.

## Usage

Return a `Y.Doc` and `Awareness` with a shared `guid` from a telefunction and bind them directly on the client:

```ts
// Editor.telefunc.ts
// Environment: server

import * as Y from 'yjs'
import { Awareness } from 'y-protocols/awareness'
import { getContext } from 'telefunc'

export async function onOpenDoc(docId: string) {
  const { user } = getContext()
  const doc = new Y.Doc({ guid: `doc:${docId}` })
  const awareness = new Awareness(doc)
  awareness.setLocalStateField('user', { name: user.name, color: user.color })
  return { doc, awareness }
}
```

```ts
// Editor.ts
// Environment: client

import { close } from 'telefunc/client'
import { onOpenDoc } from './Editor.telefunc'

export async function mountEditor(docId: string) {
  const session = await onOpenDoc(docId)
  const text = session.doc.getText('content')

  render(text.toString())
  text.observe(() => render(text.toString()))
  text.insert(0, 'Hello')

  // Call the returned cleanup on unmount to flush pending edits and clear presence:
  return () => close(session)
}
```

On a single server, documents with the same `guid` synchronize automatically across connected clients. On multiple Node servers, install `@telefunc/redis` and configure sticky sessions. On Cloudflare, follow the Workers setup.

To let a client read live updates without writing back, wrap the document with `readOnly(doc)`. `readOnly(doc)` marks that instance for future calls too. For different permissions, return separate instances with the same `guid`.

```ts
import { readOnly } from '@telefunc/yjs'

export async function onViewDoc(docId: string) {
  const doc = new Y.Doc({ guid: `doc:${docId}` })
  return readOnly(doc)
}
```

See [telefunc.com/yjs](https://telefunc.com/yjs) for the full documentation.
