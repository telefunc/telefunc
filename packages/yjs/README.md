# `@telefunc/yjs`

Yjs support for Telefunc — return a native `Y.Doc` from a telefunction and sync it across browsers and servers.

## Install

```sh
npm install @telefunc/yjs yjs y-protocols
```

The Telefunc bundler plugin (Vite, webpack, Next.js; client-only for Babel) detects `@telefunc/yjs` in your dependencies and registers it automatically. On each side the plugin doesn't compile (for example a NestJS server), add the corresponding import: `import '@telefunc/yjs/server'` in your server entry and `import '@telefunc/yjs/client'` in your client entry.

## Usage

Return a `Y.Doc` with a shared `guid` from a telefunction and use it directly on the client:

```ts
// Editor.telefunc.ts
// Environment: server

import * as Y from 'yjs'
import { Abort, getContext } from 'telefunc'

export async function onOpenDoc(docId: string) {
  const { user } = getContext()
  if (!user || !(await canOpen(user, docId))) throw Abort()

  return new Y.Doc({ guid: `doc:${docId}` })
}
```

```ts
// Editor.ts
// Environment: client

import { close } from 'telefunc/client'
import { onOpenDoc } from './Editor.telefunc'

export async function mountEditor(docId: string) {
  const doc = await onOpenDoc(docId)
  const text = doc.getText('content')

  render(text.toString())
  text.observe(() => render(text.toString()))
  text.insert(0, 'Hello')

  // Call the returned cleanup on unmount to flush pending edits:
  return () => close(doc)
}
```

To show carets, join a [room](https://telefunc.com/room) (`@telefunc/room`) that allows the page's presence (`Room.allow(room, { presence: true })`), return `me` with the document, and give your editor `me.awareness(doc)`:

```ts
import '@telefunc/yjs/awareness'

const awareness = me.awareness(doc)
```

On a single server, documents with the same `guid` synchronize automatically across connected clients. On multiple Node servers, install `@telefunc/redis` and configure sticky sessions. On Cloudflare, follow the Workers setup.

To let a client read live updates without writing back, wrap the document with `readOnly(doc)`. `readOnly(doc)` marks that instance for future calls too. For different permissions, return separate instances with the same `guid`.

```ts
import * as Y from 'yjs'
import { readOnly } from '@telefunc/yjs'
import { Abort, getContext } from 'telefunc'

export async function onViewDoc(docId: string) {
  const { user } = getContext()
  if (!user || !(await canOpen(user, docId))) throw Abort()

  const doc = new Y.Doc({ guid: `doc:${docId}` })
  return readOnly(doc)
}
```

See [telefunc.com/yjs](https://telefunc.com/yjs) for the full documentation.
