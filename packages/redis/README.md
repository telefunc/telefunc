# `@telefunc/redis`

Share Telefunc broadcasts and rooms across servers with Redis.

## Install

```sh
npm install @telefunc/redis ioredis
```

Set `REDIS_URL` on every server. Point every Telefunc server at the same Redis 5 or later.

## Setup

```ts
import IORedis from 'ioredis'
import { installRedis } from '@telefunc/redis'

const url = process.env.REDIS_URL
if (!url) throw new Error('Set REDIS_URL')
const redis = new IORedis(url)
installRedis(redis)
```

Call `installRedis()` in your server entry before using Broadcast or Room. Pass an existing ioredis client to reuse its TLS and authentication settings. To use a dedicated key and channel prefix, pass `installRedis(redis, { prefix })` (default: `tf:`, must not contain `{`). Pass a client without ioredis `keyPrefix`: `prefix` namespaces both keys and channels.

> Use `maxmemory-policy noeviction` for Room state and [sticky sessions](https://telefunc.com/stream/scale) for browser connections.

Room calls wait up to [`reconnectTimeout`](https://telefunc.com/broadcast-config) for Redis to come back.

For [Redis Cluster](https://telefunc.com/redis#redis-cluster) and [Sentinel](https://telefunc.com/redis#redis-sentinel), see [telefunc.com/redis](https://telefunc.com/redis).
