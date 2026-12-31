import { cn } from 'cn'
import { ImageDown } from 'lucide-react'
import * as m from 'motion/react-m'
import { useEffect, useRef, useState } from 'react'
import { toast } from 'sonner'
import { COMPUTER, type GameState, type Picture, type Player } from '../shared'
import { Avatar } from './Avatar'
import { celebrate } from './celebrate'
import type { GameClient, View } from './GameClient'
import { Ink } from './ink'
import { SPRING } from './motion'
import { drawPoster, sharePoster } from './poster'
import { Button } from './ui/button'
import { placeOf, whoWon } from './wording'

type Props = { client: GameClient; view: View; state: GameState }

/** The time in which a drawing is replayed. */
const REPLAY_MS = 2600

export default function Podium({ client, view, state }: Props) {
  // The scores as the game ended, also if someone leaves now.
  const [ranking] = useState(() => [...state.players].sort((a, b) => b.score - a.score))
  const [pictures, setPictures] = useState<Picture[]>([])
  const [replayed, setReplayed] = useState(0)
  const winner = ranking[0]
  useEffect(() => {
    const loadPictures = async () => setPictures((await client.ask({ type: 'pictures' })) ?? [])
    document.documentElement.style.setProperty('--turn', winner.color)
    void celebrate(ranking.map(({ color }) => color))
    void loadPictures()
  }, [client, ranking, winner])

  return (
    <main className="podium">
      <div className="flex flex-col gap-4 md:min-h-0 md:gap-6">
        <h1 className="podium-title">{whoWon(ranking, view.playerId)}</h1>
        <ol className="steps">
          {ranking.slice(0, 3).map((player) => (
            <Step key={player.id} player={player} place={placeOf(player, ranking)} />
          ))}
        </ol>
        {ranking.length > 3 && (
          <ol className="flex flex-wrap gap-2" start={4}>
            {ranking.slice(3).map((player) => (
              <li key={player.id} className="flex items-center gap-2 rounded-full bg-card py-1 pr-3 pl-1">
                <Avatar player={player} className="size-7" />
                {player.name} <b className="tabular-nums">{player.score}</b>
              </li>
            ))}
          </ol>
        )}
        <div className="flex gap-2 max-md:order-last">
          <Again client={client} view={view} state={state} />
          {pictures.length > 0 && <Share pictures={pictures} ranking={ranking} />}
        </div>
      </div>
      <ol className="gallery" aria-label="The drawings of this game">
        {pictures.map((picture, i) => (
          <Replay
            key={i}
            picture={picture}
            state={replayState(i, replayed)}
            onDone={() => setReplayed(i + 1)}
            onReplay={() => setReplayed(i)}
          />
        ))}
      </ol>
    </main>
  )
}

function Step({ player, place }: { player: Player; place: number }) {
  return (
    <m.li
      className="step"
      data-place={place}
      initial={{ y: '100%' }}
      animate={{ y: 0 }}
      transition={{ ...SPRING, stiffness: 160, damping: 17, delay: 0.15 * (3 - place) }}
    >
      <Avatar player={player} className="size-20 rounded-none md:size-32 xl:size-44" isCutOut />
      <div className="plinth">
        <b className="text-4xl font-extrabold tabular-nums md:text-5xl">{player.score}</b>
        <span className="w-full truncate font-semibold md:text-lg">{player.name}</span>
      </div>
    </m.li>
  )
}

function Again({ client, view, state }: Props) {
  const people = state.players.filter(({ id }) => id !== COMPUTER)
  const isReady = state.ready.includes(view.playerId)
  return (
    <Button size="lg" disabled={isReady} onClick={() => client.ask({ type: 'ready' })}>
      {!isReady && 'Play again'}
      {isReady && `Waiting for others: ${state.ready.length} of ${people.length}`}
    </Button>
  )
}

function Share({ pictures, ranking }: { pictures: Picture[]; ranking: Player[] }) {
  async function share() {
    const outcome = await sharePoster(await drawPoster(pictures, ranking))
    if (outcome === 'saved') toast.success('Image saved')
  }
  return (
    <Button size="lg" variant="secondary" className="bg-card hover:bg-card/80" onClick={share}>
      <ImageDown aria-hidden /> Share results
    </Button>
  )
}

type ReplayState = 'waiting' | 'running' | 'done'

function replayState(place: number, replayed: number): ReplayState {
  if (place === replayed) return 'running'
  if (place > replayed) return 'waiting'
  return 'done'
}

type ReplayProps = { picture: Picture; state: ReplayState; onDone: () => void; onReplay: () => void }

/** Draws a picture again. One runs after the other. */
function Replay({ picture, state, onDone, onReplay }: ReplayProps) {
  const canvas = useRef<HTMLCanvasElement>(null)
  const done = useRef(onDone)
  done.current = onDone
  useEffect(() => {
    if (!canvas.current) return
    const { ink, show } = scaledInk(canvas.current)
    if (state === 'waiting') return
    const isStill = matchMedia('(prefers-reduced-motion: reduce)').matches
    if (state === 'done' || isStill) {
      ink.draw(picture.shapes)
      show()
      if (state === 'running') done.current()
      return
    }
    const speed = ink.remaining(picture.shapes) / REPLAY_MS
    let before = performance.now()
    const step = (now: number) => {
      ink.draw(picture.shapes, (now - before) * speed)
      show()
      before = now
      if (ink.remaining(picture.shapes) > 0.5) frame = requestAnimationFrame(step)
      else done.current()
    }
    let frame = requestAnimationFrame(step)
    return () => cancelAnimationFrame(frame)
  }, [picture, state])

  return (
    <li>
      <button
        className={cn('print', state === 'running' && 'scale-103 rotate-0 shadow-float')}
        onClick={onReplay}
        aria-label={`Replay ${picture.word}, drawn by ${picture.artist}`}
      >
        <canvas ref={canvas} />
        <b className="md:text-lg">{picture.word}</b>
        <span className="truncate text-right">{picture.artist}</span>
      </button>
    </li>
  )
}

/** Ink that shows on a canvas of the size it has on the page, as browsers scale a large one down roughly. */
function scaledInk(canvas: HTMLCanvasElement) {
  const paper = document.createElement('canvas')
  const ink = new Ink(paper)
  canvas.width = canvas.clientWidth * devicePixelRatio
  canvas.height = canvas.clientHeight * devicePixelRatio
  const show = () => {
    const context = canvas.getContext('2d')
    if (!context) return
    context.imageSmoothingQuality = 'high'
    context.drawImage(paper, 0, 0, canvas.width, canvas.height)
  }
  return { ink, show }
}
