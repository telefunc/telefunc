# `@telefunc/room`

Add presence, messages, and media tracks to your Telefunc app. Run rooms across servers with [Redis](https://telefunc.com/redis), [Postgres](https://telefunc.com/postgres) or [Cloudflare Workers](https://telefunc.com/stream/cloudflare).

## Install

```sh
npm install @telefunc/room
```

Telefunc's plugin loads Room from your app's `package.json`. Without it, add `import '@telefunc/room/client'` to your client entry and `import '@telefunc/room/server'` to your server entry.

## Usage

Join the signed-in user on the server and let the page publish messages:

```ts
// Lobby.telefunc.ts
// Environment: server

import { Room, type RoomMeta } from '@telefunc/room'
// https://telefunc.com/authentication#3-use-it-in-your-functions
import { getSignedInUser } from './getSignedInUser'

type MemberMeta = { name: string }
type Message = { text: string }

export async function onJoinLobby() {
  const user = getSignedInUser()
  const room = await Room.getOrCreate<RoomMeta, MemberMeta, Message>('lobby')
  const me = await room.join({ identity: user.id, meta: { name: user.name } })
  Room.allow(room, { publish: true })
  return { room, me }
}
```

```ts
// Lobby.ts
// Environment: client

import { onJoinLobby } from './Lobby.telefunc'

const { room, me } = await onJoinLobby()

room.subscribe((message, { from }) => console.log(from?.meta.name, message.text))

await me.publish({ text: 'hello' })
```

In a `Room.allow()` rule, return `false` to refuse one action or `throw Abort(reason)` to close everything the telefunction returned to that page.

See [telefunc.com/room](https://telefunc.com/room) for the full documentation.
