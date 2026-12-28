# `@telefunc/yjs`

Yjs support for Telefunc — return a Yjs document from a telefunction and sync it across browsers and servers.

## Install

```sh
npm install @telefunc/yjs @telefunc/room yjs y-protocols
```

The Telefunc bundler plugin (Vite, webpack, Next.js; client-only for Babel) detects `@telefunc/yjs` in your dependencies and registers it automatically. On each side the plugin doesn't compile (for example a NestJS server), add the corresponding import: `import '@telefunc/yjs/server'` in your server entry and `import '@telefunc/yjs/client'` in your client entry.

## Usage

Return a `Doc`, which is a Yjs `Y.Doc` with an ID, from a telefunction and use it directly on the client:

```ts
// Editor.telefunc.ts
// Environment: server

import { Doc } from '@telefunc/yjs'
import { Abort, getContext } from 'telefunc'

export async function onOpenDoc(docId: string) {
  const { user } = getContext()
  if (!user || !(await canOpen(user, docId))) throw Abort()

  const doc = new Doc(`doc:${docId}`)
  Doc.allow(doc, { edit: true })
  return doc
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

To show carets, join a [room](https://telefunc.com/room) that allows the page's presence (`Room.allow(room, { presence: true })`), return `me` with the document, and give your editor `me.awareness(doc)`:

```ts
import '@telefunc/yjs/awareness'

const awareness = me.awareness(doc)
```

On a single server, documents with the same ID synchronize automatically across connected clients. On multiple Node servers, install `@telefunc/redis` and configure sticky sessions. On Cloudflare, follow the Workers setup.

A page can read the document you return, and edit it only if you allow it. Pass functions to check while the document is open:

```ts
Doc.allow(doc, {
  edit: () => canEdit(user, docId),
  read: () => canOpen(user, docId),
})
```

A change that the `edit` function refuses, or that is too large to send, is undone on the page, and `doc.onError(callback)` tells you there. Once `read` returns `false`, the document closes on that page.

To save documents, open them with `Doc.open(id, { load, save })`, and call `Doc.close(id)` before you delete one.

See [telefunc.com/yjs](https://telefunc.com/yjs) for the full documentation.
