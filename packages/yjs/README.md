# `@telefunc/yjs`

Yjs support for Telefunc — return a Yjs document from a telefunction and sync it across browsers and servers.

## Install

```sh
npm install @telefunc/yjs @telefunc/room yjs y-protocols
```

The Telefunc bundler plugin (Vite, webpack, Next.js; client-only for Babel) detects `@telefunc/yjs` in your dependencies and registers it automatically. On each side the plugin doesn't compile (for example a NestJS server), add the corresponding import: `import '@telefunc/yjs/server'` in your server entry and `import '@telefunc/yjs/client'` in your client entry.

## Usage

A document lives in a [room](https://telefunc.com/room). Open it there, and say how your app loads and saves it:

```ts
// Editor.telefunc.ts
// Environment: server

import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import { Abort, getContext } from 'telefunc'

export async function onOpenDoc(docId: string) {
  const { user } = getContext()
  if (!user || !(await canOpen(user, docId))) throw Abort()

  const room = await Room.getOrCreate(`doc:${docId}`)
  const doc = await Doc.open({
    room,
    name: 'text',
    load: () => db.docs.getBytes(docId), // Returns null for a new document
    save: (bytes) => db.docs.updateBytes(docId, bytes), // Updates the existing row
  })
  Doc.allow(doc, { edit: true })
  return { doc }
}
```

On the page, `doc` is a Yjs `Y.Doc`:

```ts
// Editor.ts
// Environment: client

import { close } from 'telefunc/client'
import { onOpenDoc } from './Editor.telefunc'

export async function mountEditor(docId: string) {
  const { doc } = await onOpenDoc(docId)
  const text = doc.getText('content')

  render(text.toString())
  text.observe(() => render(text.toString()))
  text.insert(0, 'Hello')

  // Call the returned cleanup on unmount to flush pending edits:
  return () => close(doc)
}
```

To show the others' carets, give your editor `doc.awareness()`. To show yours too, `return { room, doc }`, allow the page to join with `Room.allow(room, { join: true, presence: true })`, and pass `me`:

```ts
const me = await room.join({ meta: { name: 'Alice' } })
const awareness = doc.awareness(me)
```

On a single server, a document synchronizes automatically across connected clients. On multiple Node servers, install `@telefunc/redis` and configure sticky sessions. On Cloudflare, follow the Workers setup.

A page can read the document you return, and edit it only if you allow it. Pass functions to check while the document is open:

```ts
Doc.allow(doc, {
  edit: () => canEdit(user, docId),
  read: () => canOpen(user, docId),
})
```

A change that the `edit` function refuses, or that is too large to send, is undone on the page, and `doc.onError(callback)` tells you there. Once `read` returns `false`, the document closes on that page.

Telefunc reconnects by itself. When your server restarts, or the user is offline for longer than `reconnectTimeout`, the document closes: `doc.isClosed` is `true`, and `doc.onChange(callback)` tells you. Call the telefunction again to go on with the same document, with what the user wrote meanwhile.

Call `Doc.close({ room, name })` before you delete a document.

See [telefunc.com/yjs](https://telefunc.com/yjs) for the full documentation.
