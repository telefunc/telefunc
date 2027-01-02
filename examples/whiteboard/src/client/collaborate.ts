export { collaborate }

import {
  CaptureUpdateAction,
  getVisibleSceneBounds,
  isInvisiblySmallElement,
  reconcileElements,
  restoreElements,
  zoomToFitBounds,
} from '@excalidraw/excalidraw'
import type { RemoteExcalidrawElement } from '@excalidraw/excalidraw/data/reconcile'
import type { ExcalidrawElement, ExcalidrawFreeDrawElement } from '@excalidraw/excalidraw/element/types'
import type { AppState, Collaborator, ExcalidrawImperativeAPI, SocketId } from '@excalidraw/excalidraw/types'
import type { ParticipantPresence } from '@telefunc/room'
import type * as Y from 'yjs'
import { isNewer } from '../isNewer'
import { LIMITS } from '../limits'
import type { Person, Presence } from '../people'
import { glide } from './glide'
import { glidePointers, type Peers } from './glidePointers'
import type { Session } from './useSession'

const SEND_EVERY_MS = 33

/** Makes an Excalidraw editor live: its elements are a `Y.Doc`, and the people on it a room. */
function collaborate(editor: ExcalidrawImperativeAPI, session: Session, show: (peers: Peers) => void): () => void {
  const stopElements = shareElements(editor, session)
  const stopPeople = sharePeople(editor, session, show)
  return () => {
    stopElements()
    stopPeople()
  }
}

/** Sends what you change to the server, and shows what others change. */
function shareElements(editor: ExcalidrawImperativeAPI, { doc, draw }: Session) {
  const board = doc.getMap<ExcalidrawElement>('elements')
  /** The last version of each element that was sent or received */
  const known = new Map<string, ExcalidrawElement>()
  const unsent = new Map<string, ExcalidrawElement>()
  const moving = new Map<string, ExcalidrawElement>()
  const motion = glide(step)
  let isSending = false

  function onChange(elements: readonly ExcalidrawElement[], appState: AppState) {
    const missed: ExcalidrawElement[] = []
    for (const element of elements) {
      const latest = known.get(element.id)
      if (isNewer(element, latest)) {
        if (isInvisiblySmallElement(element)) continue
        // Excalidraw changes its elements in place
        const copy = { ...element }
        moving.delete(copy.id)
        known.set(copy.id, copy)
        unsent.set(copy.id, copy)
      } else if (latest && isNewer(latest, element) && !isInUse(element, appState)) {
        if (moving.has(element.id) === false) missed.push(latest)
      }
    }
    if (missed.length > 0) show(missed)
    // It fails once the connection was lost for long. After "Reconnect", the board gets what's newer here.
    if (unsent.size > 0 && isSending === false) send().catch(() => {})
  }

  /** Sends one batch at a time. The server answers once it wants the next one. */
  async function send() {
    isSending = true
    while (unsent.size > 0) {
      const batch = [...unsent.values()]
      unsent.clear()
      const [problem] = await Promise.all([draw(batch), sleep(SEND_EVERY_MS)])
      if (problem) editor.setToast({ message: problem, closable: true, duration: 8000 })
    }
    isSending = false
  }

  function receive(ids: Iterable<string>) {
    const received: ExcalidrawElement[] = []
    for (const id of ids) {
      const element = board.get(id)
      if (!element || !isNewer(element, known.get(id))) continue
      const from = moving.get(id) ?? known.get(id)
      known.set(id, element)
      if (from && canGlide(from, element) && editor.getAppState().selectedElementIds[id] !== true) {
        moving.set(id, from)
        motion.start()
      } else {
        moving.delete(id)
        received.push(element)
      }
    }
    if (received.length > 0) show(received)
  }

  // Only the editor sees the intermediate positions. Each keeps the version that came from the board.
  function step(share: number) {
    const changes: ExcalidrawElement[] = []
    for (const [id, from] of moving) {
      const to = known.get(id)
      if (to === undefined) continue
      const next = advance(from, to, share)
      if (next === to) moving.delete(id)
      else moving.set(id, next)
      changes.push(next)
    }
    if (changes.length > 0) show(changes)
    return moving.size > 0
  }

  function show(received: ExcalidrawElement[]) {
    const remote = received.flatMap((element) => restoreElements([element], null))
    editor.updateScene({
      elements: reconcileElements(
        editor.getSceneElementsIncludingDeleted(),
        remote as RemoteExcalidrawElement[],
        editor.getAppState(),
      ),
      // Undo only takes back your own changes
      captureUpdate: CaptureUpdateAction.NEVER,
    })
  }

  const onBoardChange = (event: Y.YMapEvent<ExcalidrawElement>) => receive(event.keysChanged)
  board.observe(onBoardChange)
  receive(board.keys())
  onChange(editor.getSceneElementsIncludingDeleted(), editor.getAppState())
  const stopSending = editor.onChange(onChange)
  // Start a local edit with the whole stroke or shape.
  const stopPointer = editor.onPointerDown(() => step(1))
  return () => {
    stopPointer()
    motion.stop()
    stopSending()
    board.unobserve(onBoardChange)
  }
}

function canGlide(from: ExcalidrawElement, to: ExcalidrawElement) {
  if (from.isDeleted || to.isDeleted || from.type !== to.type) return false
  if (from.type === 'freedraw' && to.type === 'freedraw' && from.points.length < to.points.length) {
    return from.x === to.x && from.y === to.y
  }
  return from.width === to.width && from.height === to.height && (from.x !== to.x || from.y !== to.y)
}

function advance(from: ExcalidrawElement, to: ExcalidrawElement, share: number): ExcalidrawElement {
  if (share === 1) return to
  if (from.type === 'freedraw' && to.type === 'freedraw' && from.x === to.x && from.y === to.y) {
    return advanceLine(from, to, share)
  }
  const dx = to.x - from.x
  const dy = to.y - from.y
  if (Math.hypot(dx, dy) < 0.5) return to
  return { ...to, x: from.x + dx * share, y: from.y + dy * share }
}

/** Follow the original path by distance. Two consecutive samples can be a whole screen apart. */
function advanceLine(from: ExcalidrawFreeDrawElement, to: ExcalidrawFreeDrawElement, share: number) {
  const end = from.points.at(-1)
  if (end === undefined) return to
  const start = from.points.length - 1
  let previous = end
  let remaining = 0
  for (const point of to.points.slice(start)) {
    remaining += Math.hypot(point[0] - previous[0], point[1] - previous[1])
    previous = point
  }
  let reach = Math.max(1, remaining * share)
  previous = end
  for (let i = start; i < to.points.length; i++) {
    const point = to.points[i]
    const dx = point[0] - previous[0]
    const dy = point[1] - previous[1]
    const length = Math.hypot(dx, dy)
    if (length > reach) {
      const tip = structuredClone(previous)
      tip[0] += dx * (reach / length)
      tip[1] += dy * (reach / length)
      return { ...to, points: [...to.points.slice(0, i), tip], pressures: to.pressures.slice(0, i + 1) }
    }
    reach -= length
    previous = point
  }
  return to
}

/** While you change an element, `reconcileElements()` keeps yours, and the others' shows afterwards. */
function isInUse({ id }: ExcalidrawElement, appState: AppState): boolean {
  const { newElement, resizingElement, editingTextElement } = appState
  return [newElement?.id, resizingElement?.id, editingTextElement?.id].includes(id)
}

/** Shows where others point and what they selected, and tells them the same of you. */
function sharePeople(editor: ExcalidrawImperativeAPI, session: Session, show: (peers: Peers) => void) {
  const { room, me } = session
  let people: readonly ParticipantPresence<Person, never, Presence>[] = []
  const pointers = glidePointers(show)

  function showPeople() {
    const peers: Peers = new Map()
    const collaborators = new Map<SocketId, Collaborator>()
    for (const { participant, state } of people) {
      const { id, meta } = participant
      const person = { id, username: meta.name, isCurrentUser: id === me.id }
      if (person.isCurrentUser) {
        collaborators.set(id as SocketId, person)
        continue
      }
      const { pointer, button, selectedElementIds } = state
      peers.set(id, { ...meta, pointer, button, selectedElementIds })
      let laser
      if (pointer?.tool === 'laser') laser = { ...pointer, renderCursor: false, laserColor: meta.color }
      collaborators.set(id as SocketId, { ...person, pointer: laser, button })
    }
    editor.updateScene({ collaborators })
    pointers.moveTo(peers)
  }

  /** Shows what the person you follow sees. */
  function follow() {
    const appState = editor.getAppState()
    const followed = people.find(({ participant }) => participant.id === appState.userToFollow?.socketId)
    if (!followed?.state?.view) return
    editor.updateScene(zoomToFitBounds({ appState, bounds: followed.state.view, fitToViewport: true }))
  }

  let following = editor.getAppState().userToFollow
  const stops = [
    pointers.stop,
    room.onPresence((next) => {
      people = next
      showPeople()
      follow()
    }),

    editor.onChange((_elements, appState) => {
      pointers.refresh()
      if (appState.userToFollow !== following) {
        following = appState.userToFollow
        if (following) follow()
      }
      const selected = Object.entries(appState.selectedElementIds).slice(0, LIMITS.selection)
      const before = me.presence?.selectedElementIds
      if (
        before === undefined ||
        Object.keys(before).length !== selected.length ||
        selected.some(([id]) => before[id] !== true)
      ) {
        me.updatePresence({ selectedElementIds: Object.fromEntries(selected) })
      }
      // Two people who follow each other would zoom out forever
      if (appState.userToFollow) return
      const view = getVisibleSceneBounds(appState)
      if (view.some((v, i) => v !== me.presence?.view?.[i])) me.updatePresence({ view: [...view] })
    }),
  ]
  return () => stops.forEach((stop) => stop())
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
