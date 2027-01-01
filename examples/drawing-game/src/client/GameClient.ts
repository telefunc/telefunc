export { GameClient }
export type { View }

import { RoomError } from '@telefunc/room/client'
import { Abort, close } from 'telefunc/client'
import { onJoinGame } from '../Game.telefunc'
import { LIMITS } from '../limits'
import { addMark, COMPUTER, NEW_GAME } from '../shared'
import type { Answers, GameState, Line, Message, Pen, Secret } from '../shared'
import type { Mark, Request, Shape } from '../server/messages'
import { Sketch } from './sketch'
import { visitorKey } from './storage'

type Joined = Awaited<ReturnType<typeof onJoinGame>>
type RequestOf<T extends Request['type']> = Extract<Request, { type: T }>

/** What the page shows. */
type View = {
  /** `lost` is when the connection didn't come back, `resting` when nobody looked for a while, and `busy` when too
   *  many come from this network. */
  status: 'joining' | 'playing' | 'reconnecting' | 'lost' | 'resting' | 'full' | 'busy'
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
/** A page that is hidden or paused for longer leaves, so that it costs nothing. The score is kept. */
const REST_AFTER_MS = 60_000

/** This page's side of a game: it joins, and keeps what there is to show. */
class GameClient {
  readonly sketch = new Sketch()
  pen: Pen | null = null
  onPenChange = () => {}
  /** This player's own pen, while the arrow keys move it: a mouse or a finger shows where it is by itself. */
  keyPen: Pen | null = null
  private view: View = {
    status: 'joining',
    playerId: '',
    state: null,
    away: new Set(),
    secretTurn: 0,
    word: '',
    choices: [],
    lines: [],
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

  /** Asks the host. Returns `null` without an answer: to who asks too often, or while another server takes over. */
  async ask<T extends Request['type']>(request: RequestOf<T>): Promise<Answers[T] | null> {
    if (!this.joined) await this.join()
    if (!this.joined) return null
    try {
      return await send(this.joined, request)
    } catch (err) {
      if (err instanceof RoomError) return null
      throw err
    }
  }

  /** Shows on this page at once, and is sent in small batches. */
  draw(shape: Shape): void {
    if (shape.type === 'fill' && this.sketch.fills >= LIMITS.fillsPerDrawing) return
    this.sketch.add({ ...shape, turn: this.sketch.turn })
    addMark(this.unsent, shape)
    this.sending ??= setTimeout(() => this.sendMarks(), SEND_EVERY_MS)
  }

  undo(): void {
    this.sendMarks()
    this.sketch.add({ type: 'undo', turn: this.sketch.turn })
    this.publish({ type: 'undo', turn: this.sketch.turn })
  }

  showKeyPen(pen: Pen | null): void {
    if (this.keyPen === pen) return
    this.keyPen = pen
    this.onPenChange()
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
    this.joined?.me.publish({ mark }).catch(() => {})
  }

  /** Joins the game, or comes back to it. Callers meanwhile share the attempt. */
  join(): Promise<void> {
    this.joining ??= this.tryToJoin().finally(() => (this.joining = null))
    return this.joining
  }

  private async tryToJoin(): Promise<void> {
    this.show({ status: 'joining' })
    let joined: Joined | null = null
    try {
      joined = await onJoinGame(this.gameId, visitorKey())
      await this.follow(joined)
      this.joined = joined
    } catch (err) {
      if (joined) void close(joined)
      this.show({ status: statusOf(err) })
    }
  }

  private async follow(joined: Joined): Promise<void> {
    const { room, me, host } = joined
    me.listen((message) => this.learn(message as Secret))
    room.onPresence((people) => {
      const artist = people.find(({ participant }) => participant.identity === this.view.state?.artist)
      this.pen = artist?.state ?? null
      this.onPenChange()
    })
    me.onDisconnect(() => this.show({ status: 'reconnecting' }))
    me.onReconnect(() => this.show({ status: 'playing' }))
    me.onLeave(() => {
      if (this.joined !== joined) return
      this.joined = null
      this.show({ status: 'lost' })
    })

    const missed = await send(joined, { type: 'catchUp' })
    this.clockOffset = missed.now - Date.now()
    this.sketch.replace(missed.turn, missed.shapes)
    const { playerId, turn, word, choices, lines } = missed
    this.show({ status: 'playing', playerId, secretTurn: turn, word, choices, lines, ...stateOf(joined) })
    const showState = () => this.showState(stateOf(joined))
    room.onChange(showState)
    host.onChange(showState)
    // The room kept what was published meanwhile
    room.subscribe((message: Message, { seq }) => {
      if (seq <= missed.seq) return
      if ('line' in message) this.addLine(message.line)
      else this.sketch.add(message.mark)
    })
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
    this.show({ lines: [...this.view.lines, line].slice(-LIMITS.lines) })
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

async function send<T extends Request['type']>({ me, host }: Joined, request: RequestOf<T>): Promise<Answers[T]> {
  // `send()` can't know the type of an answer.
  return (await me.send(host, request, { ack: true })) as Answers[T]
}

function statusOf(err: unknown): View['status'] {
  if (!(err instanceof Abort)) return 'lost'
  if (err.abortValue === 'full') return 'full'
  return 'busy'
}

function stateOf({ room, host }: Joined): Pick<View, 'state' | 'away'> {
  const state = { ...NEW_GAME, ...host.meta }
  const { participants } = room.snapshot()
  const connected = participants.filter(({ isConnected }) => isConnected).map(({ identity }) => identity)
  const away = state.players.map(({ id }) => id).filter((id) => id !== COMPUTER && !connected.includes(id))
  return { state, away: new Set(away) }
}
