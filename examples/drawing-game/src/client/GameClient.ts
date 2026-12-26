export { GameClient }
export type { View }

import { RoomError } from '@telefunc/room/client'
import { Abort, close } from 'telefunc/client'
import { onJoinGame } from '../Game.telefunc'
import { addMark, COMPUTER } from '../shared'
import type { Answers, GameState, Line, Message, Pen, Secret } from '../shared'
import type { Mark, Request, Shape } from '../server/messages'
import { Sketch } from './sketch'
import { visitorKey } from './storage'

type Joined = Awaited<ReturnType<typeof onJoinGame>>
type RequestOf<T extends Request['type']> = Extract<Request, { type: T }>

/** What the page shows. */
type View = {
  /** `resting` is when nobody looked for a while, `busy` when too many come from this network. */
  status: 'joining' | 'playing' | 'reconnecting' | 'resting' | 'full' | 'busy'
  playerId: string
  state: GameState | null
  /** The players whose connection dropped. */
  away: ReadonlySet<string>
  /** What only this player knows, in the turn `secretTurn`. */
  secretTurn: number
  word: string
  choices: string[]
  lines: Line[]
}

const SEND_EVERY_MS = 33
const RETRY_MS = 500
/** Past the end of a phase by this much, the server that hosted the game is gone. */
const OVERDUE_MS = 4_000
/** A page that is hidden or paused for longer leaves, so that it costs nothing. The score is kept. */
const REST_AFTER_MS = 60_000

/** This page's side of a game: it joins, stays joined, and keeps what there is to show. */
class GameClient {
  readonly sketch = new Sketch()
  pen: Pen | null = null
  private view: View = {
    ...{ status: 'joining', playerId: '', state: null, away: new Set() },
    ...{ secretTurn: 0, word: '', choices: [], lines: [] },
  }
  private readonly listeners = new Set<() => void>()
  private readonly gameId: string
  private joined: Joined | null = null
  private joining: Promise<void> | null = null
  private unsent: Shape[] = []
  private sending: ReturnType<typeof setTimeout> | undefined
  private resting: ReturnType<typeof setTimeout> | undefined
  /** The server's clock, minus this one's. */
  private clockOffset = 0

  constructor(gameId: string) {
    this.gameId = gameId
    void this.join()
    setInterval(() => {
      const { state, status } = this.view
      if (status !== 'playing' || !state) return
      if (this.timeLeft(state) < -OVERDUE_MS) void this.join()
    }, 1000)
    document.addEventListener('visibilitychange', () => this.updateRest())
  }

  subscribe = (listener: () => void) => {
    this.listeners.add(listener)
    return () => this.listeners.delete(listener)
  }
  getView = () => this.view

  timeLeft({ endsAt }: GameState): number {
    return endsAt - (Date.now() + this.clockOffset)
  }

  /** Asks the host. If it is gone, joining again starts another one, which gets the request too.
   *  Returns `null` to who asks too often. */
  async ask<T extends Request['type']>(request: RequestOf<T>): Promise<Answers[T] | null> {
    if (!this.joined) await this.join()
    try {
      return await this.send(request)
    } catch (err) {
      if (!(err instanceof RoomError)) throw err
      if (err.code === 'NOT_ALLOWED') return null
      await this.join()
      return await this.send(request)
    }
  }

  /** Shows on this page at once, and is sent in small batches. */
  draw(shape: Shape): void {
    this.sketch.add({ ...shape, turn: this.sketch.turn })
    addMark(this.unsent, shape)
    this.sending ??= setTimeout(() => this.sendMarks(), SEND_EVERY_MS)
  }

  undo(): void {
    this.sendMarks()
    this.sketch.add({ type: 'undo', turn: this.sketch.turn })
    this.publish({ type: 'undo', turn: this.sketch.turn })
  }

  movePen(pen: Pen | null): void {
    this.joined?.me.setPresence(pen)
  }

  private sendMarks(): void {
    clearTimeout(this.sending)
    this.sending = undefined
    for (const shape of this.unsent) this.publish({ ...shape, turn: this.sketch.turn })
    this.unsent = []
  }

  private publish(mark: Mark): void {
    // Refused once the time is up.
    this.joined?.me.publish({ mark }, { track: 'drawing' }).catch(() => {})
  }

  private async send<T extends Request['type']>(request: RequestOf<T>): Promise<Answers[T]> {
    if (!this.joined) throw new Error('Not in a game yet.')
    const { me, hostId } = this.joined
    // `send()` can't know the type of an answer.
    return (await me.send(hostId, request, { ack: true })) as Answers[T]
  }

  /** Joins until it works. Callers meanwhile share the attempt. */
  private join(): Promise<void> {
    this.joining ??= this.tryToJoin().finally(() => (this.joining = null))
    return this.joining
  }

  private async tryToJoin(): Promise<void> {
    const previous = this.joined
    this.joined = null
    if (previous) {
      this.show({ status: 'reconnecting' })
      void close(previous)
    }
    while (!this.joined) {
      try {
        this.joined = await onJoinGame(this.gameId, visitorKey())
        await this.follow(this.joined)
      } catch (err) {
        this.joined = null
        if (err instanceof Abort && err.abortValue === 'full') return this.show({ status: 'full' })
        if (err instanceof Abort && err.abortValue === 'busy') return this.show({ status: 'busy' })
        if (!(err instanceof Abort)) console.warn(err)
        await new Promise((resolve) => setTimeout(resolve, RETRY_MS))
      }
    }
  }

  private async follow(joined: Joined): Promise<void> {
    const { room, me } = joined
    // The marks that arrive before the drawing they belong to.
    let early: { mark: Mark; seq: number }[] | null = []
    room.subscribe(
      (message: Message, { seq }) => {
        if (!('mark' in message)) return
        if (early) early.push({ mark: message.mark, seq })
        else this.sketch.add(message.mark)
      },
      { track: 'drawing' },
    )
    room.subscribe((message: Message) => {
      if ('line' in message) this.addLine(message.line)
    })
    me.listen((message) => this.learn(message as Secret))
    room.onPresence((people) => {
      const artist = people.find(({ participant }) => participant.identity === this.view.state?.artist)
      this.pen = artist?.state ?? null
    })
    me.onDisconnect(() => this.show({ status: 'reconnecting' }))
    me.onReconnect(() => this.show({ status: 'playing' }))
    me.onLeave(() => {
      if (this.joined === joined) void this.join()
    })

    const missed = await this.send({ type: 'catchUp' })
    this.clockOffset = missed.now - Date.now()
    this.sketch.replace(missed.turn, missed.shapes)
    for (const { mark, seq } of early) if (seq > missed.seq) this.sketch.add(mark)
    early = null
    const { playerId, turn, word, choices, lines } = missed
    this.show({ status: 'playing', playerId, secretTurn: turn, word, choices, lines, ...stateOf(joined) })
    room.onChange(() => this.showState(stateOf(joined)))
  }

  private showState({ state, away }: Pick<View, 'state' | 'away'>): void {
    if (state) this.sketch.startTurn(state.turn)
    this.show({ state, away })
    this.updateRest()
  }

  private updateRest(): void {
    if (document.hidden || this.view.state?.phase === 'paused') {
      this.resting ??= setTimeout(() => this.rest(), REST_AFTER_MS)
      return
    }
    clearTimeout(this.resting)
    this.resting = undefined
    if (this.view.status === 'resting') void this.join()
  }

  private rest(): void {
    if (!this.joined) return
    const { joined } = this
    this.joined = null
    this.show({ status: 'resting' })
    void close(joined)
  }

  private addLine(line: Line): void {
    this.show({ lines: [...this.view.lines, line].slice(-60) })
  }

  private learn(secret: Secret): void {
    if ('line' in secret) return this.addLine(secret.line)
    this.show({ word: '', choices: [], ...secret, secretTurn: secret.turn })
  }

  private show(changes: Partial<View>): void {
    this.view = { ...this.view, ...changes }
    for (const listener of this.listeners) listener()
  }
}

function stateOf({ room }: Joined): Pick<View, 'state' | 'away'> {
  const { meta, participants } = room.snapshot()
  const connected = participants.filter(({ isConnected }) => isConnected).map(({ identity }) => identity)
  const away = meta.players.map(({ id }) => id).filter((id) => id !== COMPUTER && !connected.includes(id))
  return { state: meta, away: new Set(away) }
}
