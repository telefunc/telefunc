// The rules of the game. A hidden participant of the room runs them, so the word stays on the server.
export { Game }
export type { GameRoom }

import { Room, type LocalParticipant } from '@telefunc/room'
import { colors } from '../guests'
import { LIMITS } from '../limits'
import { addMark, COMPUTER, NEW_GAME, visibleShapes } from '../shared'
import type { Answers, CatchUp, GameState, Line, Message, Pen } from '../shared'
import type { Phase, Picture, Player, Secret } from '../shared'
import { doodle, recognize } from './computer'
import { openingDrawing, openingWord } from './opening'
import { Request, type Shape } from './messages'
import { hide, judge, newName, pickWords } from './words'

type GameRoom = Room<{}, {}, Message, Pen>
type GameHost = LocalParticipant<Partial<GameState>, Message, Pen>

const CHOOSE_MS = 15_000
const DRAW_MS = 70_000
const REVEAL_MS = 6_000
const PODIUM_MS = 60_000
/** With this much of the time left, one more letter shows. */
const HINTS_AT = [0.55, 0.3]
/** An artist who is gone for longer loses the turn: a reload takes less. */
const AWAY_MS = 6_000
/** The game waits after this many turns in which nobody did anything. */
const IDLE_TURNS = 2
const FOREVER_MS = 2 ** 31 - 1

const COMPUTER_DRAWS_EVERY_MS = 120
const COMPUTER_GUESSES_EVERY_MS = 3_000

class Game {
  private readonly room: GameRoom
  private readonly host: GameHost
  private readonly state: GameState
  /** Everyone who has been here, so that who comes back finds their score. */
  private readonly players = new Map<string, Player>()

  private word = ''
  private choices: string[] = []
  private readonly usedWords = new Set<string>()
  private shapes: Shape[] = []
  private lastSeq = 0
  private lines: Line[] = []
  private pictures: Picture[] = []

  private lastActiveTurn = 0
  private timers: ReturnType<typeof setTimeout>[] = []
  private endPhase = () => {}
  private someoneCame = () => {}
  private isOver = false

  /** Runs the game of `room` on this server. It goes on from the host's `meta`, which outlives a server. */
  static run(room: GameRoom, host: GameHost): () => void {
    const game = new Game(room, host)
    void game.play()
    return () => game.stop()
  }

  private constructor(room: GameRoom, host: GameHost) {
    this.room = room
    this.host = host
    const saved = { ...NEW_GAME, ...host.meta }
    this.state = { ...saved, players: [], ready: [] }
    this.lastActiveTurn = this.state.turn
    for (const player of saved.players) this.players.set(player.id, { ...player })

    host.listen((message, { from }) => this.answer(from?.identity, message))
    room.onJoin(({ identity }) => this.welcome(identity))
    room.onLeave(() => {
      this.show({})
      this.endIfAllGuessed()
    })
    room.subscribe((message, { seq }) => this.record(message, seq))
  }

  private stop(): void {
    this.isOver = true
    this.endPhase()
    this.someoneCame()
  }

  // The course of a game

  private async play(): Promise<void> {
    while (!this.isOver) {
      for (let round = this.state.round; round <= this.state.rounds; round++) await this.playRound(round)
      await this.phase('podium', PODIUM_MS)
      this.startOver()
    }
  }

  /** Everyone draws once, in the order in which they came. Who comes during the round gets a turn too. */
  private async playRound(round: number): Promise<void> {
    const haveDrawn = new Set<string>()
    while (true) {
      await this.someoneIsHere()
      const artist = this.playersHere().find((player) => !haveDrawn.has(player.id))
      if (!artist) return
      haveDrawn.add(artist.id)
      this.state.round = round
      await this.playTurn(artist)
    }
  }

  private async playTurn(artist: Player): Promise<void> {
    if (this.state.turn - this.lastActiveTurn >= IDLE_TURNS) await this.phase('paused', FOREVER_MS)
    for (const player of this.players.values()) player.gain = 0
    this.word = ''
    this.shapes = []
    this.lines = []
    this.state.turn++
    this.state.artist = artist.id
    this.state.hint = ''

    const word = await this.chooseWord(artist)
    if (this.isAway(artist)) return
    await this.draw(artist, word)
    await this.reveal(artist, word)
  }

  private async chooseWord(artist: Player): Promise<string> {
    if (artist.id === COMPUTER && this.state.turn === 1) return openingWord()
    const alone = this.playersHere().some((player) => player.id === COMPUTER)
    this.choices = pickWords(3, { used: this.usedWords, alone })
    if (artist.id === COMPUTER) return this.choices[0]
    this.tell(artist, { turn: this.state.turn, choices: this.choices })
    this.endIfAway(artist)
    await this.phase('choosing', CHOOSE_MS)
    return this.word || this.choices[0]
  }

  private async draw(artist: Player, word: string): Promise<void> {
    this.word = word
    this.usedWords.add(word)
    this.tell(artist, { turn: this.state.turn, word })
    HINTS_AT.forEach((left, i) => {
      this.after(DRAW_MS * (1 - left), () => this.show({ hint: hide(word, i + 1) }))
    })
    let finish = () => {}
    if (artist.id === COMPUTER) finish = this.drawDoodle(word)
    else if (this.playersHere().some((player) => player.id === COMPUTER)) this.guessAlong()
    this.endIfAway(artist)
    await this.phase('drawing', DRAW_MS, { hint: hide(word, 0) })
    finish()
  }

  private async reveal(artist: Player, word: string): Promise<void> {
    const guessers = this.playersHere().filter((player) => player.id !== artist.id)
    const gains = guessers.reduce((sum, player) => sum + player.gain, 0)
    artist.gain = Math.round(gains / Math.max(1, guessers.length) / 10) * 10
    artist.score += artist.gain
    if (this.shapes.length > 0) {
      const picture = { word, artist: artist.name, shapes: this.shapes }
      this.pictures = [...this.pictures, picture].slice(-LIMITS.pictures)
    }
    this.word = ''
    await this.phase('reveal', REVEAL_MS, { hint: word })
  }

  private startOver(): void {
    this.pictures = []
    this.usedWords.clear()
    for (const player of this.players.values()) player.score = 0
    this.state.round = 1
    this.state.ready = []
  }

  // The computer, which plays while you are alone

  /** Draws step by step. Returns what draws the rest at once. */
  private drawDoodle(word: string): () => void {
    let steps: Shape[]
    if (this.state.turn === 1) steps = openingDrawing(word)
    else steps = doodle(word)
    const publish = (shape: Shape) => {
      const mark = { ...shape, turn: this.state.turn }
      this.send(this.host.publish({ mark }))
    }
    this.every(COMPUTER_DRAWS_EVERY_MS, () => {
      const step = steps.shift()
      if (step) publish(step)
    })
    return () => {
      const rest: Shape[] = []
      for (const step of steps) addMark(rest, step)
      rest.forEach(publish)
    }
  }

  /** Guesses by the lines alone, the likeliest word first. */
  private guessAlong(): void {
    const tried = new Set<string>()
    this.every(COMPUTER_GUESSES_EVERY_MS, () => {
      const shapes = visibleShapes(this.shapes)
      const computer = this.player(COMPUTER)
      if (computer.gain > 0 || !shapes.some((shape) => shape.type === 'line')) return
      const guess = recognize(shapes).find((word) => !tried.has(word))
      if (!guess) return
      tried.add(guess)
      this.guess(computer, guess)
    })
  }

  // What players do

  private answer(identity: string | null | undefined, message: unknown): unknown {
    if (!identity) return null
    const request = Request.parse(message)
    const player = this.player(identity)
    if (request.type === 'catchUp') return this.catchUp(player)
    if (request.type === 'pictures') return this.pictures

    this.lastActiveTurn = this.state.turn
    if (this.state.phase === 'paused') this.endPhase()
    if (request.type === 'guess') return this.guess(player, request.text)
    if (request.type === 'choose') this.choose(player, request.word)
    if (request.type === 'rename') this.rename(player, request.name)
    if (request.type === 'ready') this.setReady(player)
    return null
  }

  private guess(player: Player, text: string): Answers['guess'] {
    const line = this.line('guess', player, text)
    if (this.knowsWord(player)) {
      // They may talk about it among themselves.
      for (const other of this.playersHere()) if (this.knowsWord(other)) this.tell(other, { line })
      return 'told'
    }
    const verdict = judge(text, this.word)
    if (this.word && verdict === 'correct') this.solve(player)
    if (!this.word || verdict === 'wrong') this.say(line)
    return verdict
  }

  private solve(player: Player): void {
    const timeLeft = (this.state.endsAt - Date.now()) / DRAW_MS
    player.gain = 50 + Math.round(45 * timeLeft) * 10
    player.score += player.gain
    this.say(this.line('solved', player))
    this.tell(player, { turn: this.state.turn, word: this.word })
    this.show({})
    this.endIfAllGuessed()
  }

  private choose(player: Player, word: string): void {
    if (this.state.phase !== 'choosing' || player.id !== this.state.artist) return
    if (!this.choices.includes(word)) return
    this.word = word
    this.endPhase()
  }

  private rename(player: Player, name: string): void {
    const taken = this.playersHere().some((other) => other !== player && other.name === name)
    if (!taken) player.name = name
    this.show({})
  }

  private setReady(player: Player): void {
    if (this.state.phase !== 'podium') return
    const ready = new Set(this.state.ready).add(player.id)
    this.show({ ready: [...ready] })
    if (this.playersHere().every(({ id }) => id === COMPUTER || ready.has(id))) this.endPhase()
  }

  private catchUp(player: Player): CatchUp {
    const { shapes, lines, lastSeq } = this
    const { turn, artist } = this.state
    const missed: CatchUp = {
      playerId: player.id,
      now: Date.now(),
      turn,
      shapes,
      lines,
      seq: lastSeq,
      word: '',
      choices: [],
    }
    if (this.knowsWord(player)) missed.word = this.word
    if (player.id === artist) missed.choices = this.choices
    return missed
  }

  /** Keeps the lines and the drawing, for who comes later and for the end. */
  private record(message: Message, seq: number): void {
    this.lastSeq = seq
    if ('line' in message) {
      this.lines = [...this.lines, message.line].slice(-LIMITS.lines)
      return
    }
    if (message.mark.turn !== this.state.turn) return
    addMark(this.shapes, message.mark)
    if (this.state.artist !== COMPUTER) this.lastActiveTurn = this.state.turn
  }

  // Who is here

  private welcome(identity: string | null): void {
    if (!identity) return
    this.player(identity)
    this.lastActiveTurn = this.state.turn
    if (this.state.phase === 'paused') this.endPhase()
    this.someoneCame()
    this.show({})
  }

  /** The player with this id, who is new to the game if it doesn't know them. */
  private player(id: string): Player {
    const known = this.players.get(id)
    if (known) return known
    let name = 'Computer'
    let color = '#d07a10'
    if (id !== COMPUTER) {
      const people = [...this.players.values()].filter((player) => player.id !== COMPUTER)
      name = newName(people.map((player) => player.name))
      color = colors[people.length % colors.length]
    }
    const player = { id, name, color, score: 0, gain: 0 }
    this.players.set(id, player)
    return player
  }

  /** In the order in which they came. The computer joins in while there is one player. */
  private playersHere(): Player[] {
    const ids = new Set(this.room.getParticipants().map(({ identity }) => identity))
    const people = [...this.players.values()].filter((player) => ids.has(player.id))
    if (people.length !== 1) return people
    return [this.player(COMPUTER), ...people]
  }

  private isAway({ id }: Player): boolean {
    if (id === COMPUTER) return false
    return !this.room.getParticipants().some(({ identity, isConnected }) => identity === id && isConnected)
  }

  private async someoneIsHere(): Promise<void> {
    while (this.playersHere().length === 0 && !this.isOver) {
      await new Promise<void>((resolve) => (this.someoneCame = resolve))
    }
  }

  /** The artist does from the choice on: naming one of the three words would give it away too. */
  private knowsWord(player: Player): boolean {
    const { phase, artist } = this.state
    if (player.id === artist) return phase === 'choosing' || phase === 'drawing'
    return phase === 'drawing' && player.gain > 0
  }

  // Time

  /** Shows a phase until its time is up, or `endPhase()`. It takes the timers started for it along. */
  private async phase(phase: Phase, lasts: number, changes: Partial<GameState> = {}): Promise<void> {
    if (!this.isOver) {
      this.show({ phase, lasts, endsAt: Date.now() + lasts, ...changes })
      await new Promise<void>((resolve) => {
        this.endPhase = resolve
        this.after(lasts, resolve)
      })
    }
    for (const timer of this.timers) clearTimeout(timer)
    this.timers = []
  }

  private after(ms: number, callback: () => void): void {
    this.timers.push(setTimeout(callback, ms))
  }

  private every(ms: number, callback: () => void): void {
    this.timers.push(setInterval(callback, ms))
  }

  private endIfAllGuessed(): void {
    if (this.state.phase !== 'drawing') return
    const guessers = this.playersHere().filter(({ id }) => id !== this.state.artist)
    if (guessers.length > 0 && guessers.every(({ gain }) => gain > 0)) this.endPhase()
  }

  private endIfAway(artist: Player): void {
    let lastSeen = Date.now()
    this.every(1000, () => {
      if (!this.isAway(artist)) lastSeen = Date.now()
      if (Date.now() - lastSeen > AWAY_MS) this.endPhase()
    })
  }

  // What players see

  /** Changes what everyone sees. */
  private show(changes: Partial<GameState>): void {
    Object.assign(this.state, changes)
    // The artist stays on the list until the turn ends, also after leaving.
    const players = new Set(this.playersHere())
    const artist = this.players.get(this.state.artist)
    if (artist) players.add(artist)
    this.state.players = [...players]
    // A phase and its artist must reach everyone together, even if the previous write failed.
    this.send(this.host.setMeta(this.state))
  }

  private line(type: Line['type'], player: Player, text = ''): Line {
    return { type, turn: this.state.turn, playerId: player.id, name: player.name, text }
  }

  private say(line: Line): void {
    this.send(this.host.publish({ line }))
  }

  private tell({ id }: Player, secret: Secret): void {
    if (id !== COMPUTER) this.send(Room.send(this.room.id, { identity: id }, secret))
  }

  /** Whoever a message can't reach has left, and catches up when they are back. */
  private send(sending: Promise<unknown>): void {
    sending.catch((error) => {
      if (!this.isOver) console.error(error)
    })
  }
}
