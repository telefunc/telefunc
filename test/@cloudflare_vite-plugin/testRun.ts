export { testRun }
export { testCloudflareBindings }

import { autoRetry, expect, expectLog, getServerUrl, page, test } from '@brillout/test-e2e'
import type { Page, WebSocket } from 'playwright-chromium'
import {
  sendRefusedWarning,
  sessionEndedByUnreadable,
  testCounter,
  testRunClassic,
  testSessionEnd,
  upgradeStatus,
  withNetworkConditions,
  type SessionEndPage,
} from '../../test/utils'
import { fieldOf, listOf, numberAt, numberOf, present, textAt, textListOf, textOf } from '../checked'

function testRun(cmd: 'pnpm run dev' | 'pnpm run preview') {
  const isDev = cmd === 'pnpm run dev'
  // First, so no session Durable Object exists in the isolate yet.
  testBroadcastPublishFromWorker()
  testSubscribeOutsideSession()
  // Before any page loads a .telefunc file, which would register Room.
  testRoomRoleFromWorker()
  testCloudflareBindings()
  let killingSession = false
  testRunClassic(cmd, {
    tolerateError: (log) =>
      log.logText.includes('Detected multiple renderers concurrently rendering') ||
      // The Channel/Chat streaming (SSE) connection surfaces a benign
      // `net::ERR_ALPN_NEGOTIATION_FAILED` browser error; the channel still works
      // (the message flow is asserted by testChannel()/testChat()).
      log.logText.includes('ERR_ALPN_NEGOTIATION_FAILED') ||
      // workerd logs a response it wrote to a connection the browser closed as it navigated away,
      // before the request's signal could report it: "Broken pipe" and "Connection reset by peer" are both that write.
      (log.logText.includes('disconnected: ::write(') &&
        (log.logText.includes('Broken pipe') || log.logText.includes('Connection reset by peer'))) ||
      // testRefusedPresence()'s authority refuses a connection, and the subscription it ended is reported.
      log.logText.includes('Test: the authority refused the connection') ||
      log.logText.includes('Backend subscription closed: text:refused-presence') ||
      // testEndedConnection() and testRestartWhilePublishing() reset an object, which workerd reports.
      log.logText.includes('Test: the object was reset') ||
      // testRoomStorage()'s server listener throws, as a test of what Room does then.
      log.logText.includes('Test: a listener throws') ||
      // testRefusedDelivery()'s session refuses a delivery, which its relay reports.
      log.logText.includes('Test: the session refused the delivery') ||
      // testLossyBurst() holds a session's deliveries, on a slow machine for longer than a session may answer none.
      log.logText.includes("Cloudflare Broadcast delivery of 'lossy-burst:") ||
      // testRoomRefusedMessage()'s private message, which its room reports as lost.
      log.logText.includes("Room delivery handoff of 'row-limit:") ||
      // testKilledSession()'s session dies taking a delivery, which workerd and its relay report.
      log.logText.includes('Test: the session was killed') ||
      (killingSession && log.logText.includes('NOSENTRY reporting trace with exception outcome')),
  })
  testTodolist()
  testChannel()
  testChannelOversized()
  testSessionEnd(channelPageSessionEnd)
  testBacklog()
  testChat()
  testChatMembers()
  testUnsubscribeTwice()
  testResubscribe()
  testRefusedPresence()
  testRefusedDelivery()
  const setKilling = (active: boolean) => {
    killingSession = active
  }
  testKilledSession(setKilling)
  testRoomKilledSession(setKilling)
  testLossyBurst()
  testEndedConnection()
  testColdPublish()
  testPublishOrder()
  testRoom()
  // Under `vite dev`, @cloudflare/vite-plugin awaits each Durable Object call apart, so one stub's calls can run out of order.
  if (!isDev) testRoomOrderAcrossSessions()
  if (!isDev) testRestartWhilePublishing()
  if (!isDev) testRoomJoinRoundTrip()
  testRoomJoinInbox()
  testRoomAcrossSessions()
  testRoomAcrossRegions()
  testRoomCreatedInRegion()
  testRoomStorage()
  testRoomHostingAtCommit()
  testRoomRefusedMessage()
  testServerFirst()
}

function testBroadcastPublishFromWorker() {
  test('Broadcast.publish() from the Worker, outside any session', async () => {
    const response = await fetch(getServerUrl() + '/__broadcast-publish-from-worker')
    expect(response.status).toBe(204)
  })
}

function testSubscribeOutsideSession() {
  test('Broadcast.subscribe() from the Worker, outside any session, throws a usage error naming what it needs', async () => {
    const response = await fetch(getServerUrl() + '/__broadcast-subscribe-from-worker')
    expect(await response.text()).toContain(
      'A Cloudflare subscription delivers to a Telefunc session: subscribe from a telefunction or a channel handler, not from outside a request.',
    )
  })
}

function testRoomRoleFromWorker() {
  test('a Room Durable Object call from the Worker, before any .telefunc file loads', async () => {
    const response = await fetch(getServerUrl() + '/__room-call-from-worker')
    expect(response.status).toBe(204)
  })
}

function testCloudflareBindings() {
  test('Cloudflare Bindings', async () => {
    await page.goto(getServerUrl() + '/')
    await testCounter()
    const bodyText = await page.textContent('body')
    expect(bodyText).toContain('someEnvVar')
    expect(bodyText).toContain('some-value')
    expect(bodyText).toContain(`pageContext.globalContext.someEnvVar === ${JSON.stringify('some-value')}`)
  })
}

function testTodolist() {
  test('To-Do list', async () => {
    await page.goto(getServerUrl() + '/todo')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    // Reset only changes the DOM if the list differs from its initial 2 items, so its response is observable
    const todoItemOld = `Buy eggs ${Math.random()}`
    const numberOfItemsBefore = await getNumberOfItems()
    await page.fill('input[type="text"]', todoItemOld)
    await page.click('button[type="submit"]')
    await autoRetry(
      async () => {
        expect(await getNumberOfItems()).toBe(numberOfItemsBefore + 1)
      },
      { timeout: 5000 },
    )
    await page.locator('button', { hasText: 'Reset' }).click()
    await autoRetry(
      async () => {
        expect(await getNumberOfItems()).toBe(3)
      },
      { timeout: 5000 },
    )
    {
      const reactText = await page.textContent('#root')
      expect(reactText).toContain('Buy milk')
      expect(reactText).not.toContain('Buy bananas')
    }
    const todoItemNew = `Buy bananas ${Math.random()}`
    await page.fill('input[type="text"]', todoItemNew)
    await page.click('button[type="submit"]')
    await autoRetry(
      async () => {
        expect(await getNumberOfItems()).toBe(4)
      },
      { timeout: 5000 },
    )
    expect(await page.textContent('#root')).toContain(todoItemNew)
    await fullPageReload()
    expect(await getNumberOfItems()).toBe(4)
    expect(await page.textContent('#root')).toContain(todoItemNew)
  })
}
// Tests the `Channel` stream use case (pages/channel): a bidirectional channel
// that streams server-pushed ticks, replies to a ping with a welcome message,
// and echoes messages back to the client.
function testChannel() {
  test('Channel: the opening telefunction reads its request context and a later SSE acknowledgement has its own scope', async () => {
    const browser = present(page.context().browser(), 'the browser')
    const context = await browser.newContext({ extraHTTPHeaders: { 'x-test-user': 'Alice' } })
    try {
      const target = await context.newPage()
      await target.routeWebSocket(/\/_telefunc/, (socket) => socket.close())
      await target.goto(getServerUrl() + '/channel')
      await target.locator('#hydrated').waitFor()
      await target.click('#connect-btn')
      await target.click('#channel-context-btn')
      await autoRetry(async () => {
        const log = await target.textContent('#log')
        expect(log).toContain('Opened by Alice')
        expect(log).toContain('Channel request: unscoped')
      })
    } finally {
      await context.close()
    }
  })

  test('Channel (stream)', async () => {
    await page.goto(getServerUrl() + '/channel')
    await autoRetry(
      async () => {
        expect(await page.locator('#hydrated').count()).toBe(1)
      },
      { timeout: 5000 },
    )
    const webSockets: string[] = []
    const onWebSocket = (ws: WebSocket) => webSockets.push(ws.url())
    page.on('websocket', onWebSocket)
    await page.click('#connect-btn')
    // The client sends a `ping` on connect and the server replies with a `welcome`.
    await autoRetry(
      async () => {
        const log = await page.textContent('#log')
        expect(log).toContain('Connected!')
        expect(log).toContain('{"type":"welcome"}')
      },
      { timeout: 10000 },
    )
    // The channel moves to WebSocket, though +server.ts assigns config.channel after the adapter. The page opens it
    // over SSE and upgrades once its RECONCILED arrives, so the welcome may come before the WebSocket opens.
    await autoRetry(
      async () => {
        expect(webSockets.some((url) => new URL(url).pathname === '/_telefunc')).toBe(true)
      },
      { timeout: 10000 },
    )
    await page.click('#channel-context-btn')
    await autoRetry(async () => expect(await page.textContent('#log')).toContain('Channel request: unscoped'))
    page.off('websocket', onWebSocket)
    // The page's own origin opened it; a page of another site may not. The Worker answers it 403, which the dev and
    // preview server of @cloudflare/vite-plugin, handing upgrades to the Worker, passes on.
    expect(await upgradeStatus('https://another-site.example')).toBe(403)
    // The server's warning comes through its own output, apart from the connection.
    await autoRetry(() => expectLog('A WebSocket upgrade from https://another-site.example was refused'), {
      timeout: 5000,
    })
    // The server pushes a `tick` message every second.
    await autoRetry(
      async () => {
        expect(await page.textContent('#log')).toContain('{"type":"tick","count":1}')
      },
      { timeout: 10000 },
    )
    // The server echoes messages back to the client.
    const echoText = `echo-${Math.random()}`
    await page.fill('#echo-input', echoText)
    await page.click('#send-echo-btn')
    await autoRetry(
      async () => {
        const log = (await page.textContent('#log')) ?? ''
        // Once for the outgoing message, once for the server's echo back.
        const occurrences = log.split(echoText).length - 1
        expect(occurrences >= 2).toBe(true)
      },
      { timeout: 10000 },
    )
    await page.click('#disconnect-btn')
    await autoRetry(
      async () => {
        expect(await page.textContent('#log')).toContain('Disconnected')
      },
      { timeout: 5000 },
    )
  })
}

const channelPageSessionEnd: SessionEndPage = {
  title:
    "Channel: a session the server ends tells the channel its cause by the WebSocket's close, its code and reason as the browser hands them to the page, and the page opens no other WebSocket",
  async open(own) {
    // The channel's data comes on the WebSocket once the page moved to it: the move is over.
    let dataOnWebSocket = false
    own.on('websocket', (socket) => {
      socket.on('framereceived', ({ payload }) => {
        if (typeof payload !== 'string' && payload.includes('"tick"')) dataOnWebSocket = true
      })
    })
    await own.goto(getServerUrl() + '/channel')
    await autoRetry(async () => {
      expect(await own.locator('#hydrated').count()).toBe(1)
    })
    await own.click('#connect-btn')
    await autoRetry(
      async () => {
        expect(dataOnWebSocket).toBe(true)
      },
      { timeout: 10000 },
    )
  },
  async ended(own) {
    expect(await own.textContent('#log')).toContain(`Closed: ${sessionEndedByUnreadable}`)
  },
}

function testChannelOversized() {
  test('Channel: a 32 MiB message is refused, and the channel keeps working', async () => {
    await page.goto(getServerUrl() + '/channel')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#connect-btn')
    await autoRetry(async () => {
      expect(await page.textContent('#log')).toContain('{"type":"welcome"}')
    })
    // `sendBinary()` throws at the call: the page logs the refusal, and not the send.
    await page.click('#send-oversized-btn')
    await autoRetry(async () => {
      expect(await page.textContent('#log')).toContain('Refused: ')
    })
    expect(await page.textContent('#log')).not.toContain('binary: 32 MiB')
    const echoText = `echo-${Math.random()}`
    await page.fill('#echo-input', echoText)
    await page.click('#send-echo-btn')
    await autoRetry(async () => {
      expect(await page.textContent('#log')).toContain(`{"type":"echo","text":"${echoText}"}`)
    })
  })
}

// Tests the `BroadcastChannel` pub/sub use case (pages/chat): joining subscribes to
// the channel, whose server-side `onOpen` publishes a "joined" system message that is
// broadcast back to the subscribed client. This exercises the full BroadcastChannel
// round-trip (subscribe → onOpen → publish → client delivery → render).
function testChat() {
  test('Chat (broadcast channel)', async () => {
    await page.goto(getServerUrl() + '/chat')
    await autoRetry(
      async () => {
        expect(await page.locator('#hydrated').count()).toBe(1)
      },
      { timeout: 5000 },
    )
    const username = `user-${Math.floor(Math.random() * 1e6)}`
    await page.fill('input[placeholder="Pick a username..."]', username)
    await page.locator('button', { hasText: 'Join' }).click()
    // Joining opens the channel, whose `onOpen` publishes a system "joined" message
    // that is broadcast back to the subscribed client.
    await autoRetry(
      async () => {
        expect(await page.textContent('#root')).toContain(`${username} joined`)
      },
      { timeout: 10000 },
    )
    // `onOpen` also publishes two binary greetings from one reused buffer: each arrives as published.
    await autoRetry(async () => {
      const text = present(await page.textContent('#root'), 'the text of #root')
      expect(text).toContain(`welcome ${username}`)
      expect(text).toContain(`${username} is online`)
      expect(text.indexOf(`welcome ${username}`)).lessThan(text.indexOf(`${username} is online`))
    })
  })
}

function testBacklog() {
  test('Backlog: 24 MiB the server sends nobody awaiting to a page that stops reading all go out, and arrive whole and in order once it reads, the channel open', async () => {
    expect(await sendToStalledPage(1500)).toBe(0)
  })

  test("Backlog: of 96 MiB the same way, those past Cloudflare's default maxMemory of 64 MiB are refused, and the rest arrive in order, the channel open", async () => {
    expect(await sendToStalledPage(6000)).greaterThan(0)
    expectLog(sendRefusedWarning)
  })

  /** Returns how many were refused. */
  async function sendToStalledPage(count: 1500 | 6000) {
    await page.goto(getServerUrl() + '/backlog')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#backlog-open')
    const channelId = await autoRetry(async () => {
      const id = fieldOf(await shownJson(page, '#backlog-state'), 'channelId')
      expect(id).not.toBe(null)
      return textOf(id)
    })
    const runUrl = `${getServerUrl()}/backlog-run?channel=${channelId}`
    await page.click(`#backlog-run-${count}`)
    await autoRetry(async () => {
      expect(await (await fetch(runUrl)).json()).deep.equal({ started: true })
    })
    // A page that reads nothing: what the server sends waits on the way. The page can't see the run while stalled.
    const { sent, refused } = await withNetworkConditions({ downloadThroughput: 1, uploadThroughput: -1 }, async () => {
      await fetch(runUrl, { method: 'POST' })
      // The run reports nothing until its sends are done.
      return await autoRetry(async () => {
        const run = await jsonOf(await fetch(runUrl))
        return { sent: numberAt(run, 'sent'), refused: numberAt(run, 'refused') }
      })
    })
    expect(sent).toBe(count)
    await autoRetry(
      async () => {
        const state = await shownJson(page, '#backlog-state')
        expect(fieldOf(state, 'received')).toBe(count - refused)
        expect(fieldOf(state, 'outOfOrder')).toBe(0)
        expect(fieldOf(state, 'closeErr')).toBe(null)
      },
      { timeout: 30_000 },
    )
    return refused
  }
}

function testChatMembers() {
  test('Chat: members in separate browsers each get every message published after they joined, once', async () => {
    const browser = present(page.context().browser(), 'the browser')
    const names = ['member-1', 'member-2', 'member-3'].map((name) => `${name}-${Math.floor(Math.random() * 1e6)}`)
    const members: (typeof page)[] = []
    for (const name of names) {
      const member = await (await browser.newContext()).newPage()
      members.push(member)
      await member.goto(getServerUrl() + '/chat')
      await autoRetry(async () => {
        expect(await member.locator('#hydrated').count()).toBe(1)
      })
      await member.fill('input[placeholder="Pick a username..."]', name)
      await member.locator('button', { hasText: 'Join' }).click()
      await autoRetry(async () => {
        expect(await member.locator('#messages').textContent()).toContain(`${name} joined`)
      })
    }
    // Each member's onOpen publishes `<name> joined` and two binary greetings.
    await autoRetry(async () => {
      for (const [i, member] of members.entries()) {
        const messages = await member.locator('#messages > div').allTextContents()
        const later = names.slice(i)
        expect(messages.filter((text) => text.endsWith(' joined'))).deep.equal(later.map((name) => `${name} joined`))
        expect(messages.filter((text) => text.startsWith('welcome ')).sort()).deep.equal(
          later.map((name) => `welcome ${name}`).sort(),
        )
      }
    })
    for (const member of members) await member.context().close()
  })
}

function testUnsubscribeTwice() {
  test("Broadcast: a subscriber whose sibling's unsubscribe ran twice still gets what a page in another session publishes", async () => {
    const url = `${getServerUrl()}/unsubscribe-twice?key=unsubscribe-twice:${Math.random()}`
    await page.goto(url)
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#subscribe')
    await autoRetry(async () => {
      expect(fieldOf(await shownJson(page, '#unsubscribe-twice-state'), 'subscribed')).toBe(true)
    })
    // Another browser context is another session, routed by its own token.
    const publisher = await (await present(page.context().browser(), 'the browser').newContext()).newPage()
    await publisher.goto(url)
    await autoRetry(async () => {
      expect(await publisher.locator('#hydrated').count()).toBe(1)
    })
    // Each try publishes again: another session's publish may reach the key's authority before the subscriber's connection.
    await autoRetry(
      async () => {
        await publisher.click('#publish')
        await page.click('#read')
        expect(fieldOf(await shownJson(page, '#unsubscribe-twice-state'), 'received')).include('hello')
      },
      { timeout: 10_000 },
    )
    await publisher.context().close()
  })
}

function testResubscribe() {
  test("Broadcast: a subscriber that arrives as its key's last one leaves keeps getting publishes", async () => {
    await page.goto(getServerUrl() + '/resubscribe')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#resubscribe')
    await autoRetry(async () => {
      expect(fieldOf(await shownJson(page, '#resubscribe-state'), 'subscribed')).toBe(true)
    })
    // What nobody wants for a second is given up at the key's authority.
    await page.waitForTimeout(2_000)
    await page.click('#publish')
    await autoRetry(
      async () => {
        expect(fieldOf(await shownJson(page, '#resubscribe-state'), 'received')).deep.equal(['hello'])
      },
      { timeout: 5000 },
    )
  })
}

function testRefusedPresence() {
  test("Broadcast: a publish made while the key's authority refuses its subscriber's connection settles, the subscriber is removed, and the one the app subscribes again receives the next publish once", async () => {
    await page.goto(getServerUrl() + '/refused-presence')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#subscribe')
    // The authority refused the connection: the subscription's `opened` rejected, and the publish made meanwhile settled.
    await autoRetry(async () => {
      const state = await shownJson(page, '#refused-presence-state')
      // The subscriber's `opened` keeps the refusal of its first connection.
      expect({ published: fieldOf(state, 'published'), opened: fieldOf(state, 'opened') }).deep.equal({
        published: true,
        opened: 'rejected',
      })
    })
    await page.click('#publish')
    await autoRetry(async () => {
      expect(fieldOf(await shownJson(page, '#refused-presence-state'), 'received')).deep.equal(['again'])
    })
  })
}

function testEndedConnection() {
  async function restart(cut: 'empty' | 'before' | 'during') {
    await page.goto(getServerUrl() + '/ended-connection')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    const state = () => shownJson(page, '#ended-connection-state')
    await page.click('#subscribe')
    await autoRetry(async () => expect(await state()).deep.equal({ received: [], reported: [] }))
    const key = await page.locator('#ended-connection-key').innerText()
    const response = await fetch(`${getServerUrl()}/__reset-key?key=${key}&cut=${cut}`)
    expect(response.status).toBe(200)
    expect(await jsonOf(response)).toBe(true)
    return async () => {
      await page.click('#read')
      return await state()
    }
  }

  test('Broadcast: a subscriber that missed nothing before a restart gets the next messages in order', async () => {
    const read = await restart('empty')
    await page.click('#publish')
    await autoRetry(async () => {
      expect(await read()).deep.equal({ received: ['meanwhile', 'after'], reported: [] })
    })
  })

  for (const cut of ['before', 'during'] as const) {
    test(`Broadcast: a cut ${cut} delivery followed by a restart reports one loss`, async () => {
      const read = await restart(cut)
      await autoRetry(async () => {
        const state = await read()
        expect(fieldOf(state, 'received')).deep.equal([])
        expect(listOf(fieldOf(state, 'reported')).length).toBe(1)
      })
    })
  }
}

function testRefusedDelivery() {
  test('Broadcast: a publish a session Durable Object refuses to take reaches it as it connects again, and the other session at once', async () => {
    const key = `refused-delivery:${Math.random()}`
    const regions = await sessionsInTwoRegions(key)
    const received = async () => (await regions.received()).map(textListOf)
    expect(await publishFromWorker(key, 'refused')).toBe(null)
    await regions.expectRecovery()
    expect(await received()).deep.equal([
      ['refused', 'after'],
      ['refused', 'after'],
    ])
    await regions.close()
  })
}

function testKilledSession(setKilling: (active: boolean) => void) {
  test('Broadcast recovers after a session dies and resubscribes', async () => {
    const key = `killed-session:${Math.random()}`
    // Both of its pages in wnam are routed by one session token, so the second reaches
    // the Durable Object that died.
    const wnamSession = crypto.randomUUID()
    const regions = await sessionsInTwoRegions(key, { wnamSession })
    // Its page leaves first, so that the Durable Object dies with no request of the page open.
    await present(regions.sessions[0], "wnam's page").context().close()
    setKilling(true)
    try {
      await publishFromWorker(key, 'kill')
      // The subscriber died with the Durable Object: a new page in wnam subscribes again,
      // as the app would.
      regions.sessions[0] = await regions.open('p1', 'LAX', wnamSession)
      await regions.expectRecovery()
    } finally {
      setKilling(false)
    }
    await regions.close()
  })
}

function testRoomKilledSession(setKilling: (active: boolean) => void) {
  test('Room: a participant whose session dies leaves within seconds, and the room that session emptied still closes', async () => {
    const id = crypto.randomUUID()
    const [dying, watching] = await openSessions(id, ['p1', 'p2'], { p1: 'LAX', p2: 'FRA' })
    for (const page of [dying, watching]) await clickRoomCard(page, 'listen')
    await clickRoomCard(dying, 'set-presence')
    const expectPresence = (expected: unknown[]) =>
      autoRetry(async () => expect(await clickRoomCard(watching, 'presence')).deep.equal(expected))
    await expectPresence([{ page: 'p1' }])
    await clickRoomCard(watching, 'follow-emptied')
    await clickRoomCard(dying, 'empty')
    await dying.context().close()
    setKilling(true)
    try {
      await publishFromWorker(`sessions:${id}`, 'kill')
      await expectPresence([])
      await autoRetry(async () => expect(await clickRoomCard(watching, 'emptied')).toBe('closed'), { timeout: 15_000 })
    } finally {
      setKilling(false)
    }
    await watching.context().close()
  })
}

function testLossyBurst() {
  test('A slow session skips to the newest publish while its peer keeps up', async () => {
    const key = `lossy-burst:${Math.random()}`
    const regions = await sessionsInTwoRegions(key)
    const indexOf = (message: unknown) => numberOf(fieldOf(message, 'index'))
    const indexesOf = (got: unknown) => listOf(got).map(indexOf)
    const received = async () => (await regions.received()).map(indexesOf)
    const burst = async (from: number, to: number) => {
      const query = new URLSearchParams({ key, from: String(from), to: String(to) })
      expect((await fetch(`${getServerUrl()}/__lossy-burst?${query}`)).status).toBe(204)
    }
    // A burst that both sessions keep up with reaches each whole.
    await burst(0, 3)
    await autoRetry(async () => {
      for (const got of await received()) expect(got).deep.equal([0, 1, 2])
    })
    const slowPage = present(regions.sessions[0], "wnam's page")
    const holds = async (held: boolean) => {
      let button = '#release'
      if (held) button = '#hold'
      await slowPage.click(button)
      await autoRetry(async () => {
        expect(fieldOf(await shownJson(slowPage, '#refused-delivery-state'), 'held')).toBe(held)
      })
    }
    const count = 100
    const ofBurst = (got: number[]) => got.filter((index) => index >= 3)
    await holds(true)
    try {
      await burst(3, count)
      await autoRetry(async () => {
        const [slow, healthy] = (await received()).map(ofBurst)
        expect(slow).deep.equal([])
        const healthyIndexes = present(healthy, "weur's indexes")
        expect(healthyIndexes.at(-1)).toBe(count - 1)
        expect(isIncreasing(healthyIndexes)).toBe(true)
      })
    } finally {
      await holds(false)
    }
    const slow = await autoRetry(async () => {
      const [slow] = (await received()).map(ofBurst)
      const slowIndexes = present(slow, "wnam's indexes")
      expect(slowIndexes.at(-1)).toBe(count - 1)
      return slowIndexes
    })
    expect(isIncreasing(slow)).toBe(true)
    expect(slow.length).lessThan(count - 3)
    await regions.close()
  })
}

function isIncreasing(indexes: number[]): boolean {
  let previous = -Infinity
  for (const index of indexes) {
    if (index <= previous) return false
    previous = index
  }
  return true
}

/** Subscribes on `key` a session in wnam, then one in weur, each in a Durable Object of its own. */
async function sessionsInTwoRegions(key: string, { wnamSession }: { wnamSession?: string } = {}) {
  const browser = present(page.context().browser(), 'the browser')
  const state = '#refused-delivery-state'
  const open = async (name: string, colo: string, token?: string) => {
    const context = await browser.newContext()
    const cookies = [{ name: 'test-colo', value: colo, url: getServerUrl() }]
    if (token !== undefined) {
      cookies.push({ name: 'test-session', value: token, url: getServerUrl() })
    }
    await context.addCookies(cookies)
    const session = await context.newPage()
    await session.goto(`${getServerUrl()}/refused-delivery?key=${key}&page=${name}`)
    await autoRetry(async () => {
      expect(await session.locator('#hydrated').count()).toBe(1)
    })
    await session.click('#subscribe')
    await autoRetry(async () => {
      expect(fieldOf(await shownJson(session, state), 'subscribed')).toBe(true)
    })
    return session
  }
  // One after the other: in `vite dev`, a second first request to a page can get its
  // half-evaluated entry and fail.
  const sessions = [await open('p1', 'LAX', wnamSession), await open('p2', 'FRA')]
  const received = () =>
    Promise.all(
      sessions.map(async (session) => {
        await session.click('#read')
        return fieldOf(await shownJson(session, state), 'received')
      }),
    )
  const expectRecovery = async () => {
    expect(await publishFromWorker(key, 'after')).toBe(null)
    await autoRetry(async () => {
      for (const got of await received()) expect(textListOf(got)).toContain('after')
    })
  }
  const close = async () => {
    for (const session of sessions) await session.context().close()
  }
  return { sessions, open, received, expectRecovery, close }
}

/** Publishes `message` to `key` from the Worker: what publish() rejected with, or null. */
async function publishFromWorker(key: string, message: string) {
  const query = new URLSearchParams({ key, message })
  const answer = await jsonOf(await fetch(`${getServerUrl()}/__refused-delivery-publish?${query}`))
  return fieldOf(answer, 'rejected')
}

function testRoom() {
  test('Room inside a telefunction', async () => {
    await page.goto(getServerUrl() + '/room')
    await autoRetry(
      async () => {
        expect(await page.textContent('#room-result')).toBe(JSON.stringify({ joined: 1, received: ['hello'] }))
      },
      { timeout: 10000 },
    )
  })
}

function testRoomOrderAcrossSessions() {
  test('Room and Broadcast: what two sessions publish at once reaches each in the order each called it, and both in the same order', async () => {
    const id = crypto.randomUUID()
    const pages = await openSessions(id, ['p1', 'p2'])
    for (const page of pages) expect(await clickRoomCard(page, 'order-subscribe')).toBe('subscribed')
    await Promise.all(pages.map((page) => clickRoomCard(page, 'order-publish')))
    const calls = Array.from({ length: 30 }, (_, i) => i + 1)
    await autoRetry(async () => {
      const [first, second] = await Promise.all(pages.map((page) => clickRoomCard(page, 'order-received')))
      for (const lane of ['broadcast', 'room'] as const) {
        for (const from of ['p1', 'p2']) {
          const own = textListOf(fieldOf(first, lane)).filter((message) => message.startsWith(`${from}:`))
          expect({ lane, own }).deep.equal({ lane, own: calls.map((n) => `${from}:${n}`) })
        }
        expect({ lane, second: fieldOf(second, lane) }).deep.equal({ lane, second: fieldOf(first, lane) })
      }
    })
    for (const page of pages) await page.context().close()
  })
}

function testRestartWhilePublishing() {
  test("Room and Broadcast: what a page publishes as the room's and the key's Durable Object restart reaches each session once, in order, and no publish fails", async () => {
    const id = crypto.randomUUID()
    const pages = await openSessions(id, ['restart', 'listens'])
    for (const page of pages) expect(await clickRoomCard(page, 'order-subscribe')).toBe('subscribed')
    expect(await clickRoomCard(present(pages[0], 'the page that publishes'), 'order-publish')).toBe('published')
    const restarted = await fetch(`${getServerUrl()}/__restarted?id=${id}`)
    expect(await jsonOf(restarted)).deep.equal({ room: true, key: true })
    const messages = Array.from({ length: 30 }, (_, i) => `restart:${i + 1}`)
    for (const page of pages) {
      await autoRetry(async () => {
        expect(await clickRoomCard(page, 'order-received')).deep.equal({ broadcast: messages, room: messages })
      })
    }
    for (const page of pages) await page.context().close()
  })
}

function testRoomJoinRoundTrip() {
  test("Room: a join reaches the room's authority as one write, which takes its inbox", async () => {
    const id = crypto.randomUUID()
    const [session] = await openSessions(id, ['p1'])
    await fetch(`${getServerUrl()}/__room-calls`, { method: 'PUT' })
    expect(await clickRoomCard(session, 'join')).toBe('joined')
    await autoRetry(async () => {
      const calls = listOf(await jsonOf(await fetch(`${getServerUrl()}/__room-calls`)))
      const methods = calls
        .filter((call) => textAt(call, 'object') === `__telefunc_room__:join:${id}`)
        .map((call) => textAt(call, 'method'))
      // The join's own write, and any other write that could carry a join: an operation, or the inbox taken alone.
      const writes = methods.filter(
        (method) => method === 'runJoinWithInbox' || method === 'runOperation' || method === 'take(inbox)',
      )
      expect(writes).deep.equal(['runJoinWithInbox'])
    })
    await fetch(`${getServerUrl()}/__room-calls`, { method: 'DELETE' })
    await session.context().close()
  })
}

function testRoomJoinInbox() {
  test('Room: a join into a room that closes while its inbox registers rejects at once with the closed room', async () => {
    await openRoomPage()
    const result = await clickRoomCard(page, 'join-closing', 90_000)
    expect(fieldOf(result, 'joined')).toBe(false)
    expect(textAt(fieldOf(result, 'failure'), 'message').startsWith('Room is closed: join-closing:')).toBe(true)
    expect(numberAt(result, 'seconds')).lessThan(5)
  })

  test('Room: a join the authority refuses rejects with the refusal, leaves no member, and the other participant sees no join of it', async () => {
    await openRoomPage()
    const result = await clickRoomCard(page, 'join-refused')
    expect({
      joined: fieldOf(result, 'joined'),
      members: fieldOf(result, 'members'),
      seen: fieldOf(result, 'seen'),
    }).deep.equal({
      joined: false,
      members: 1,
      seen: ['next'],
    })
    expect(textAt(fieldOf(result, 'failure'), 'message')).toBe('Test: the authority refused the inbox')
  })
}

function testRoomAcrossSessions() {
  test('Room and Broadcast: two sessions listening in one isolate each get a message once, on their own listeners', async () => {
    const id = crypto.randomUUID()
    const pages = await openSessions(id, ['p1', 'p2'])
    for (const page of pages) await clickRoomCard(page, 'listen')
    await clickRoomCard(pages[0], 'publish')
    await autoRetry(async () => {
      for (const page of pages) {
        expect(textListOf(await clickRoomCard(page, 'received')).sort()).deep.equal(['broadcast:hello', 'room:hello'])
      }
    })
    for (const page of pages) await page.context().close()
  })

  test("Room: a participant's presence in one session reaches the other sessions", async () => {
    const id = crypto.randomUUID()
    const pages = await openSessions(id, ['p1', 'p2'])
    for (const page of pages) await clickRoomCard(page, 'listen')
    await clickRoomCard(present(pages[0], 'p1'), 'set-presence')
    await autoRetry(async () =>
      expect(await clickRoomCard(present(pages[1], 'p2'), 'presence')).deep.equal([{ page: 'p1' }]),
    )
    const late = await openSessions(id, ['p3'])
    for (const page of late) await clickRoomCard(page, 'listen')
    await autoRetry(async () =>
      expect(await clickRoomCard(present(late[0], 'p3'), 'presence')).deep.equal([{ page: 'p1' }]),
    )
    for (const page of [...pages, ...late]) await page.context().close()
  })

  test('Broadcast: a publish right after a subscribe reaches it', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'subscribe-then-publish')).deep.equal(['at-once'])
  })
}

function testRoomAcrossRegions() {
  test('Room: a message to sessions in three regions crosses to each region once, and reaches each session once', async () => {
    const id = crypto.randomUUID()
    // Los Angeles is wnam, Frankfurt and Amsterdam are weur, Tokyo is apac.
    const colos = { p1: 'LAX', p2: 'FRA', p3: 'AMS', p4: 'NRT' }
    const pages = await openSessions(id, Object.keys(colos), colos)
    for (const page of pages) await clickRoomCard(page, 'listen')
    await fetch(`${getServerUrl()}/__region-trace?message=hello`, { method: 'PUT' })
    await clickRoomCard(pages[0], 'publish')
    await autoRetry(async () => {
      for (const page of pages) {
        expect(textListOf(await clickRoomCard(page, 'received')).sort()).deep.equal(['broadcast:hello', 'room:hello'])
      }
    })
    const trace = await fetch(`${getServerUrl()}/__region-trace`)
    const shown = await jsonOf(trace)
    const forwards = listOf(fieldOf(shown, 'forwards')).map((forward) => ({
      members: textListOf(fieldOf(forward, 'members')),
    }))
    const deliveries = listOf(fieldOf(shown, 'deliveries')).map((delivery) => ({
      member: textAt(delivery, 'member'),
      region: textAt(delivery, 'region'),
    }))
    // One forward per region, each naming only that region's sessions, and one delivery to each session.
    const regionOf = new Map(deliveries.map(({ member, region }) => [member, region]))
    const forwardedRegions = forwards.map(({ members }) => [...new Set(members.map((member) => regionOf.get(member)))])
    expect(forwardedRegions.sort()).deep.equal([['apac'], ['weur'], ['wnam']])
    expect(deliveries.length).toBe(new Set(forwards.flatMap(({ members }) => members)).size)
    for (const page of pages) await page.context().close()
  })
}

function testRoomCreatedInRegion() {
  test("Room: creating a room calls only Durable Objects in its creator's region, and Room.list() finds rooms of every region", async () => {
    const id = crypto.randomUUID()
    // Los Angeles is wnam, Frankfurt is weur.
    const pages = await openSessions(id, ['p1', 'p2'], { p1: 'LAX', p2: 'FRA' })
    for (const [page, name, region] of [
      [pages[0], 'p1', 'wnam'],
      [pages[1], 'p2', 'weur'],
    ] as const) {
      await fetch(`${getServerUrl()}/__room-calls`, { method: 'PUT' })
      expect(await clickRoomCard(page, 'create')).toBe('created')
      const calls = listOf(await jsonOf(await fetch(`${getServerUrl()}/__room-calls`, { method: 'DELETE' })))
      // Other tests' rooms keep their sessions' routes and listings meanwhile: only this room's calls count.
      const room = `regions:${id}:${name}`
      const objects = new Set(
        calls
          .filter((call) => fieldOf(call, 'room') === room || textAt(call, 'object').endsWith(room))
          .map((call) => textAt(call, 'object')),
      )
      expect([...objects].sort()).deep.equal([`__telefunc_room__:${room}`, `__telefunc_room_directory__:${region}`])
    }
    expect(await clickRoomCard(pages[0], 'list-created')).deep.equal([`regions:${id}:p1`, `regions:${id}:p2`])
    for (const page of pages) await page.context().close()
  })
}

function testRoomStorage() {
  test('Room.list(): lists rooms in code point order', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'list')).deep.equal(['B', 'a', 'b', 'z', 'é', '！', '😀'])
  })

  test('Room: a retained frame larger than a SQLite row reaches a later subscriber whole', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'retain-large')).deep.equal({ size: 3 * 1024 * 1024, intact: true })
  })

  test('Room: a room closes by itself once its last member left, and is no longer listed', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'close-when-left')).deep.equal({ listed: 0 })
  })

  test('Room: a view that subscribes after another session closed its room closes, and no bug is reported', async () => {
    const id = crypto.randomUUID()
    const [holder, closer] = await openSessions(id, ['holder', 'closer'])
    await clickRoomCard(holder, 'hold-view')
    await clickRoomCard(closer, 'close-held')
    expect(await clickRoomCard(holder, 'subscribe-held')).deep.equal([])
    for (const page of [holder, closer]) await page.context().close()
  })

  test('Room: a server listener that throws is reported, and the listener beside it and the messages after it still arrive', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'throwing-listener')).deep.equal({ thrower: 2, healthy: 2 })
  })

  test("Room: an acknowledged DM whose answer is over the store's row limit tells its sender ChannelOverflowError", async () => {
    await openRoomPage()
    expect(await overRowLimit('reply-outcome')).deep.equal({ told: 'ChannelOverflowError' })
  })

  test("Room: a removal whose leave is over the store's row limit is refused with ChannelOverflowError, and the visible tab stays", async () => {
    await openRoomPage()
    expect(await overRowLimit('removal-outcome')).deep.equal({
      told: 'ChannelOverflowError',
      visible: 1,
    })
  })

  test("Room: a participant whose meta is over the store's row limit can leave and be removed", async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'large-meta-leaves')).deep.equal({
      left: 'resolved',
      removed: 'resolved',
      participants: 0,
    })
  })

  test("Room: a Room.send() of a message over the store's row limit goes through, as its commit keeps no row of it", async () => {
    await openRoomPage()
    expect(await outcomeAt('send-outcome', ROW_LIMIT_BYTES)).deep.equal({
      told: 'resolved',
      received: [ROW_LIMIT_BYTES],
    })
  })

  test('Room: a read of cells reads the cell each reference names beside its cell, by key and on every page of a prefix read', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'beside-read')).deep.equal({
      written: 'committed',
      byKey: { 'tm:a': 'lease one', 'tm:b': null },
      pages: true,
      without: 0,
      fillers: 1024,
      others: { 'tm:a': 'lease one', 'tm:b': null },
      plain: 'none',
    })
  })

  test("Room: a join over the store's row limit is refused with ChannelOverflowError, and the next join goes through", async () => {
    await openRoomPage()
    expect(await overRowLimit('join-outcome')).deep.equal({
      told: 'ChannelOverflowError',
      participants: 0,
      nextJoin: 'resolved',
    })
  })

  test("Room: a meta update over the store's row limit is refused with ChannelOverflowError, and the next update goes through", async () => {
    await openRoomPage()
    expect(await overRowLimit('meta-update-outcome')).deep.equal({
      told: 'ChannelOverflowError',
      keys: ['seed'],
      nextUpdate: 'resolved',
    })
  })

  test("Room: a handle that hears a member's track through her every track and every member's track gets each of her frames once on each listener", async () => {
    await openRoomPage()
    const each = Array.from({ length: 40 }, (_, n) => `m${n + 1}`)
    expect(await clickRoomCard(page, 'two-routes')).deep.equal({ everyTrack: each, everyMember: each })
  })

  test('Room: its meta keeps the key order its writes gave it', async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'meta-key-order')).deep.equal({
      merged: [
        ['b', 1],
        ['a', 4],
        ['c', 3],
      ],
      replaced: [
        ['z', 1],
        ['y', 2],
      ],
    })
  })
}

/** A Durable Object's SQLite storage refuses a row over 8 MiB and 34 bytes. */
const ROW_LIMIT_BYTES = 8 * 1024 * 1024 + 34

/** What the size card `card` tells of its call with a value of `length` characters. */
async function outcomeAt(card: string, length: number) {
  await page.fill('#room-length', String(length))
  return await clickRoomCard(page, card)
}

/** What `card`'s call tells one character over the longest value it takes, found by bisection between 4 KiB under the
 *  row limit and the limit, one call per try. */
async function overRowLimit(card: string) {
  let low = ROW_LIMIT_BYTES - 4096
  let high = ROW_LIMIT_BYTES
  expect(fieldOf(await outcomeAt(card, low), 'told')).toBe('resolved')
  while (high - low > 1) {
    const middle = Math.floor((low + high) / 2)
    if (fieldOf(await outcomeAt(card, middle), 'told') === 'resolved') low = middle
    else high = middle
  }
  return await outcomeAt(card, low + 1)
}

function testRoomHostingAtCommit() {
  test("Room: a Room.send() whose tab's lease ended between its lookup and its inbox commit is refused at the commit", async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'send-after-end')).deep.equal({ before: 1, after: 0 })
  })
}

function testRoomRefusedMessage() {
  test("Room: a private message the recipient's session refuses is told to its sender as lost, and the next one arrives", async () => {
    await openRoomPage()
    expect(await clickRoomCard(page, 'send-refused')).deep.equal({
      told: ['RoomError', 'resolved'],
      received: ['after'],
    })
  })
}

async function openRoomPage() {
  await page.goto(getServerUrl() + '/room')
  await autoRetry(async () => {
    expect(await page.locator('#hydrated').count()).toBe(1)
  })
}

/** Pages in browsers of their own, so each has its own Telefunc session; `colos` places a page's session in a colo's
 *  region. */
async function openSessions(id: string, names: string[], colos: Record<string, string> = {}) {
  const browser = present(page.context().browser(), 'the browser')
  return await Promise.all(
    names.map(async (name) => {
      const context = await browser.newContext()
      const colo = colos[name]
      if (colo) await context.addCookies([{ name: 'test-colo', value: colo, url: getServerUrl() }])
      const session = await context.newPage()
      await session.goto(`${getServerUrl()}/room?id=${id}&page=${name}`)
      await autoRetry(async () => {
        expect(await session.locator('#hydrated').count()).toBe(1)
      })
      return session
    }),
  )
}

/** What the room page's card `id` shows once clicked. */
async function clickRoomCard(target: Page, id: string, timeout = 30_000): Promise<unknown> {
  await target.locator('#room-card-result').evaluate((element) => {
    element.textContent = ''
  })
  await target.click(`#room-${id}`)
  await target.waitForFunction(
    () => {
      const result = document.querySelector('#room-card-result')
      if (!result) throw new Error('The page shows no #room-card-result')
      return result.textContent !== ''
    },
    undefined,
    { timeout },
  )
  return await shownJson(target, '#room-card-result')
}

/** The JSON `target` shows in the element `selector` finds. */
async function shownJson(target: Page, selector: string): Promise<unknown> {
  return JSON.parse(present(await target.textContent(selector), `the text of ${selector}`))
}

/** The JSON a response of the app's test routes carries. */
async function jsonOf(response: Response): Promise<unknown> {
  return await response.json()
}

async function getNumberOfItems() {
  return await page.evaluate(() => document.querySelectorAll('li').length)
}

async function fullPageReload() {
  await page.goto(getServerUrl() + '/')
  await testCounter()
  await page.goto(getServerUrl() + '/todo')
}

function testColdPublish() {
  test("Broadcast: a publish a listener makes in answer to a key's first publish, as its first subscriber connects, arrives", async () => {
    await page.goto(getServerUrl() + '/cold-publish')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#cold-publish')
    await autoRetry(
      async () => {
        const result = JSON.parse((await page.textContent('#cold-publish-result')) ?? 'null')
        expect(result).deep.equal({ first: 'resolved', received: ['a', 'b'] })
      },
      { timeout: 10_000 },
    )
  })
}

function testPublishOrder() {
  test('Broadcast: an unawaited loop of publishes to one key gets its seq, and arrives, in call order', async () => {
    await page.goto(getServerUrl() + '/publish-order')
    await autoRetry(async () => {
      expect(await page.locator('#hydrated').count()).toBe(1)
    })
    await page.click('#publish-order')
    await autoRetry(
      async () => {
        const result = JSON.parse((await page.textContent('#publish-order-result')) ?? 'null')
        expect(result).deep.equal({
          received: 200,
          seqInCallOrder: true,
          arrivedInSeqOrder: true,
          arrivedInCallOrder: true,
        })
      },
      { timeout: 30_000 },
    )
  })
}

function testServerFirst() {
  test("Broadcast: a channel the server subscribed to after an `await` delivers every publish to its page's object", async () => {
    // Pages on two objects, so that a subscription recorded under any one object but the page's misses on one of them.
    for (const shard of [1, 2]) {
      await page.goto(`${getServerUrl()}/server-first?session=${sessionTokenOfShard(shard)}`)
      await autoRetry(async () => {
        expect(await page.locator('#hydrated').count()).toBe(1)
      })
      await page.click('#server-first')
      await autoRetry(
        async () => {
          expect(JSON.parse((await page.textContent('#server-first-result')) ?? 'null')).deep.equal(['p1', 'p2', 'p3'])
        },
        { timeout: 15_000 },
      )
    }
  })
}

/** A session token the server routes to shard `shard` of the five `new Telefunc({ scale: 5 })` has. */
function sessionTokenOfShard(shard: number): string {
  for (;;) {
    const token = crypto.randomUUID()
    let hash = 0
    for (let i = 0; i < token.length; i++) hash = (hash * 31 + token.charCodeAt(i)) >>> 0
    if (hash % 5 === shard) return token
  }
}
