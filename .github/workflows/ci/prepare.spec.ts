import { prepare } from './prepare'
import { expect, describe, it } from 'vitest'

describe('prepare()', () => {
  it('fixture', async () => {
    const jobs = await prepare()
    expect(jobs).toMatchInlineSnapshot(`
      [
        {
          "groups": null,
          "jobCmd": "pnpm run test:units && pnpm run test:shield",
          "jobName": "Vitest",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
            {
              "node_version": "22",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": null,
        },
        {
          "groups": null,
          "jobCmd": "pnpm run test:types",
          "jobName": "TypeScript",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": null,
        },
        {
          "groups": null,
          "jobCmd": "pnpm run test:released-api",
          "jobName": "Released API",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": null,
        },
        {
          "groups": null,
          "jobCmd": "pnpm run test:redis-stores",
          "jobName": "Redis stores",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": null,
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "Vite",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
            {
              "node_version": "26",
              "os": "windows-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/authentication/.dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/authentication/.prod.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/react-streaming/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/react-streaming/.test-prod.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/room/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/room/.test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/vike/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "examples/vike/.test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "test/playground/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "test/playground/.test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "test/standaloner_without-vike/test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "test/standaloner_without-vike/test-preview-http.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "test/standaloner_without-vike/test-preview-manual.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Vite",
                },
              },
              "testFilePath": "test/standaloner_without-vike/test-preview.test.ts",
            },
          ],
        },
        {
          "groups": {
            "Bun and Deno": [
              ".test-preview.channel.bun.test.ts",
              ".test-preview.channel.deno.test.ts",
              ".test-preview.room.bun.test.ts",
              ".test-preview.room.deno.test.ts",
            ],
            "Cloudflare, SSE": [
              ".test-preview.binary-inline.sse.cloudflare.test.ts",
              ".test-preview.channel.sse.cloudflare.test.ts",
            ],
            "Cloudflare, WebSocket": [
              ".test-preview.binary-inline.upgrade.cloudflare.test.ts",
              ".test-preview.sse-inline.ws.cloudflare.test.ts",
              ".test-preview.channel.ws.cloudflare.test.ts",
            ],
            "Docker": [
              ".test-docker.binary-inline.sse.test.ts",
              ".test-docker.binary-inline.ws.test.ts",
            ],
            "Docker, Redis": [
              ".test-docker.redis-room.test.ts",
              ".test-docker.redis-cluster.test.ts",
            ],
            "Room and publish": [
              ".test-preview.room-redis.ws.test.ts",
              ".test-preview.room-timeouts.ws.test.ts",
              ".test-preview.publish.ws.test.ts",
            ],
            "binary-inline, SSE and Node adapters": [
              ".test-preview.binary-inline.sse.test.ts",
              ".test-preview.binary-inline.node.test.ts",
              ".test-preview.binary-inline.readable.test.ts",
            ],
            "binary-inline, upgrade": [
              ".test-preview.binary-inline.upgrade.test.ts",
            ],
            "channel, SSE": [
              ".test-preview.channel.sse.test.ts",
              ".test-preview.channel-short-reconnect.sse.test.ts",
              ".test-preview.channel-slow-post.sse.test.ts",
              ".test-preview.channel-max-memory.sse.test.ts",
            ],
            "channel, WebSocket": [
              ".test-preview.channel.ws.test.ts",
              ".test-preview.channel-short-reconnect.ws.test.ts",
              ".test-preview.channel-slow-ping.ws.test.ts",
              ".test-preview.channel-max-memory.ws.test.ts",
            ],
            "dev, SSE": [
              ".test-dev.binary-inline.sse.test.ts",
              ".test-dev.channel.sse.test.ts",
              ".test-dev.sse-inline.sse.test.ts",
            ],
            "dev, WebSocket": [
              ".test-dev.binary-inline.upgrade.test.ts",
              ".test-dev.channel.ws.test.ts",
              ".test-dev.sse-inline.ws.test.ts",
            ],
            "sse-inline, SSE": [
              ".test-preview.sse-inline.sse.test.ts",
            ],
            "sse-inline, WebSocket": [
              ".test-preview.sse-inline.ws.test.ts",
            ],
          },
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "Playground Stream",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-dev.binary-inline.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-dev.binary-inline.upgrade.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-dev.channel.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-dev.channel.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-dev.sse-inline.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-dev.sse-inline.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-docker.binary-inline.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-docker.binary-inline.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-docker.redis-cluster.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-docker.redis-room.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.binary-inline.node.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.binary-inline.readable.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.binary-inline.sse.cloudflare.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.binary-inline.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.binary-inline.upgrade.cloudflare.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.binary-inline.upgrade.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel-max-memory.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel-max-memory.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel-short-reconnect.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel-short-reconnect.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel-slow-ping.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel-slow-post.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel.bun.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel.deno.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel.sse.cloudflare.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel.ws.cloudflare.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.channel.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.publish.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.room-redis.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.room-timeouts.ws.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.room.bun.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.room.deno.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.sse-inline.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.sse-inline.ws.cloudflare.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Playground Stream",
                },
              },
              "testFilePath": "test/playground-stream/.test-preview.sse-inline.ws.test.ts",
            },
          ],
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "Live ORM",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "Live ORM",
                },
              },
              "testFilePath": "test/live-orm/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Live ORM",
                },
              },
              "testFilePath": "test/live-orm/.test-preview.bun.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Live ORM",
                },
              },
              "testFilePath": "test/live-orm/.test-preview.deno.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Live ORM",
                },
              },
              "testFilePath": "test/live-orm/.test-preview.sse.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Live ORM",
                },
              },
              "testFilePath": "test/live-orm/.test-preview.ws.test.ts",
            },
          ],
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "React Native",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
            {
              "node_version": "26",
              "os": "windows-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "React Native",
                },
              },
              "testFilePath": "examples/babel/.test.ts",
            },
          ],
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "Cloudflare",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "examples/cloudflare-workers/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "examples/cloudflare-workers/.test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/@cloudflare_vite-plugin/test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/@cloudflare_vite-plugin/test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/@cloudflare_vite-plugin_live-d1/test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/@cloudflare_vite-plugin_live-d1/test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/@cloudflare_vite-plugin_without-vike/test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/@cloudflare_vite-plugin_without-vike/test-preview.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/cloudflare-serve/test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Cloudflare",
                },
              },
              "testFilePath": "test/cloudflare-wrangler/test-dev.test.ts",
            },
          ],
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "Next.js",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
            {
              "node_version": "26",
              "os": "windows-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "Next.js",
                },
              },
              "testFilePath": "examples/next/.dev-webpack.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Next.js",
                },
              },
              "testFilePath": "examples/next/.dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Next.js",
                },
              },
              "testFilePath": "examples/next/.prod-webpack.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "Next.js",
                },
              },
              "testFilePath": "examples/next/.prod.test.ts",
            },
          ],
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "SvelteKit",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
            {
              "node_version": "26",
              "os": "windows-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "SvelteKit",
                },
              },
              "testFilePath": "examples/svelte-kit/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "SvelteKit",
                },
              },
              "testFilePath": "examples/svelte-kit/.test-preview.test.ts",
            },
          ],
        },
        {
          "groups": null,
          "jobCmd": "pnpm exec test-e2e",
          "jobName": "https://telefunc.com",
          "jobSetups": [
            {
              "node_version": "26",
              "os": "ubuntu-latest",
            },
          ],
          "jobTests": [
            {
              "localConfig": {
                "ci": {
                  "job": "https://telefunc.com",
                },
              },
              "testFilePath": "docs/.test-dev.test.ts",
            },
            {
              "localConfig": {
                "ci": {
                  "job": "https://telefunc.com",
                },
              },
              "testFilePath": "docs/.test-preview.test.ts",
            },
          ],
        },
      ]
    `)
  })
})
