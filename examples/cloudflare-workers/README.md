Example of using Telefunc on [Cloudflare Workers](https://workers.cloudflare.com/), see [telefunc.com/stream/cloudflare](https://telefunc.com/stream/cloudflare).

To run it:

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/cloudflare-workers/
pnpm run dev
```

To put it online:

```bash
pnpm run deploy
```
