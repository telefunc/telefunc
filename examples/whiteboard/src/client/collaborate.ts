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
import type { ExcalidrawElement } from '@excalidraw/excalidraw/element/types'
import type { AppState, Collaborator, ExcalidrawImperativeAPI, SocketId } from '@excalidraw/excalidraw/types'
import type { ParticipantPresence } from '@telefunc/room'
import type * as Y from 'yjs'
import { isNewer } from '../isNewer'
import { LIMITS } from '../limits'
import type { Person, Presence } from '../people'
import { glidePointers } from './glidePointers'
import type { Session } from './useSession'

const SEND_EVERY_MS = 33

/** Makes an Excalidraw editor live: its elements are a `Y.Doc`, and the people on it a room. */
function collaborate(editor: ExcalidrawImperativeAPI, session: Session): () => void {
  const stopElements = shareElements(editor, session)
  const stopPeople = sharePeople(editor, session)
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
  let isSending = false

  function onChange(elements: readonly ExcalidrawElement[], appState: AppState) {
    const missed: ExcalidrawElement[] = []
    for (const element of elements) {
      const latest = known.get(element.id)
      if (isNewer(element, latest)) {
        if (isInvisiblySmallElement(element)) continue
        // Excalidraw changes its elements in place
        const copy = { ...element }
        known.set(copy.id, copy)
        unsent.set(copy.id, copy)
      } else if (latest && isNewer(latest, element) && !isInUse(element, appState)) {
        missed.push(latest)
      }
    }
    if (missed.length > 0) show(missed)
    // It fails once the connection was lost for long. After "Reconnect", the board gets what's newer here.
    if (!isSending) send().catch(() => {})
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
      known.set(id, element)
      received.push(element)
    }
    if (received.length > 0) show(received)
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
  return () => {
    stopSending()
    board.unobserve(onBoardChange)
  }
}

/** While you change an element, `reconcileElements()` keeps yours, and the others' shows afterwards. */
function isInUse({ id }: ExcalidrawElement, appState: AppState): boolean {
  const { newElement, resizingElement, editingTextElement } = appState
  return [newElement?.id, resizingElement?.id, editingTextElement?.id].includes(id)
}

/** Shows where others point and what they selected, and tells them the same of you. */
function sharePeople(editor: ExcalidrawImperativeAPI, { room, me }: Session) {
  let people: readonly ParticipantPresence<Person, never, Presence>[] = []
  const pointers = glidePointers((collaborators) => editor.updateScene({ collaborators }))

  function showPeople() {
    const collaborators = new Map<SocketId, Collaborator>()
    for (const { participant, state } of people) {
      const { id, meta } = participant
      const color = { background: meta.color, stroke: meta.color }
      const person = { id, username: meta.name, color, isCurrentUser: id === me.id }
      // By name, as another page could add a field that Excalidraw shows, such as `avatarUrl`
      const shown = {
        pointer: state?.pointer,
        button: state?.button,
        selectedElementIds: state?.selectedElementIds,
      }
      if (person.isCurrentUser) collaborators.set(id as SocketId, person)
      else collaborators.set(id as SocketId, { ...shown, ...person })
    }
    pointers.moveTo(collaborators)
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
      if (appState.userToFollow !== following) {
        following = appState.userToFollow
        if (following) follow()
      }
      const selected = Object.entries(appState.selectedElementIds).slice(0, LIMITS.selection)
      me.updatePresence({ selectedElementIds: Object.fromEntries(selected) })
      // Two people who follow each other would zoom out forever
      if (!appState.userToFollow) me.updatePresence({ view: [...getVisibleSceneBounds(appState)] })
    }),
  ]
  return () => stops.forEach((stop) => stop())
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
