export { starterBoard }

import * as Y from 'yjs'
import { BoardElement } from './BoardElement'

const ink = '#23262b'
const pine = '#087f5b'
const route = '#e8590c'
const water = '#1971c2'

/** A sketch of Saturday’s hike. Every label, tree and stretch of trail can be moved. */
function starterBoard(): Uint8Array {
  const doc = new Y.Doc()
  // Two people who open the same new board must start with identical elements.
  doc.clientID = 1
  const elements = doc.getMap<BoardElement>('elements')
  const add = (shape: Partial<BoardElement>) => {
    const n = elements.size + 1
    const id = shape.id ?? `trail-${n}`
    elements.set(
      id,
      BoardElement.parse({
        id,
        // Excalidraw needs each bound label immediately above its shape, even when peers restore it.
        index: `b${String(n).padStart(2, '0')}`,
        updated: 1,
        version: 1,
        versionNonce: n,
        seed: n * 293,
        angle: 0,
        strokeWidth: 2,
        strokeColor: ink,
        backgroundColor: 'transparent',
        fillStyle: 'solid',
        strokeStyle: 'solid',
        opacity: 100,
        roughness: 1,
        roundness: null,
        groupIds: [],
        frameId: null,
        boundElements: [],
        link: null,
        locked: false,
        isDeleted: false,
        ...shape,
      }),
    )
  }
  function label(x: number, y: number, text: string, size = 24, strokeColor = ink, style: Partial<BoardElement> = {}) {
    add({
      type: 'text',
      x,
      y,
      text,
      originalText: text,
      strokeColor,
      width: (text.length * size) / 2,
      height: size * 1.25,
      fontSize: size,
      fontFamily: 5,
      lineHeight: 1.25,
      autoResize: true,
      textAlign: 'left',
      verticalAlign: 'top',
      containerId: null,
      ...style,
    })
  }
  function line(x: number, y: number, points: [number, number][], style: Partial<BoardElement> = {}) {
    const xs = points.map(([x]) => x)
    const ys = points.map(([, y]) => y)
    add({
      type: 'line',
      x,
      y,
      points,
      width: Math.max(...xs) - Math.min(...xs),
      height: Math.max(...ys) - Math.min(...ys),
      startBinding: null,
      endBinding: null,
      startArrowhead: null,
      endArrowhead: null,
      ...style,
    })
  }
  function tree(x: number, y: number) {
    const groupIds = [`tree-${x}`]
    line(
      x,
      y,
      [
        [0, 0],
        [0, 20],
      ],
      { groupIds, strokeColor: pine },
    )
    line(
      x,
      y,
      [
        [0, 0],
        [-18, 0],
        [0, -40],
        [18, 0],
        [0, 0],
      ],
      { groupIds, strokeColor: pine, backgroundColor: '#96f2d7' },
    )
  }
  function stop(x: number, y: number) {
    add({ type: 'ellipse', x: x - 8, y: y - 8, width: 16, height: 16, backgroundColor: '#ffec99', strokeColor: route })
  }

  label(-384, -218, 'Saturday hike', 40)
  line(
    -384,
    -164,
    [
      [0, 0],
      [120, -4],
      [260, -1],
    ],
    { strokeColor: '#fab005', strokeWidth: 4 },
  )
  label(-382, -146, '9 km loop · 3 hours', 22)
  add({ type: 'ellipse', x: 155, y: -216, width: 82, height: 82, strokeColor: '#f08c00', backgroundColor: '#ffe066' })
  line(
    60,
    -82,
    [
      [0, 0],
      [60, -94],
      [93, -42],
      [143, -122],
      [222, 0],
      [0, 0],
    ],
    { backgroundColor: '#d0bfff', strokeColor: '#6741d9', groupIds: ['mountain'] },
  )
  line(
    179,
    -166,
    [
      [0, 0],
      [24, -38],
      [50, 3],
      [32, -6],
      [23, 4],
      [12, -5],
      [0, 0],
    ],
    { backgroundColor: '#fff', strokeColor: '#6741d9', groupIds: ['mountain'] },
  )
  label(122, -70, 'North ridge', 24, '#6741d9')

  tree(-304, -8)
  tree(-265, -24)
  tree(-225, 0)
  tree(240, 128)
  tree(282, 105)
  tree(326, 130)
  add({
    type: 'ellipse',
    id: 'lake',
    x: -110,
    y: 4,
    width: 226,
    height: 102,
    backgroundColor: '#a5d8ff',
    strokeColor: water,
    boundElements: [{ type: 'text', id: 'lake-name' }],
  })
  label(-58, 38, 'Pine Lake', 27, water, {
    id: 'lake-name',
    containerId: 'lake',
    textAlign: 'center',
    verticalAlign: 'middle',
  })
  line(
    -262,
    128,
    [
      [0, 0],
      [112, -52],
      [94, -136],
      [230, -239],
      [293, -191],
      [309, -144],
      [429, -118],
      [441, -42],
      [300, 22],
      [140, 67],
      [0, 0],
    ],
    {
      strokeColor: route,
      strokeWidth: 3,
      strokeStyle: 'dashed',
      roundness: { type: 2 },
    },
  )
  stop(-262, 128)
  stop(47, -16)
  stop(38, 150)
  label(-382, 94, 'Start', 26, route)
  label(-383, 135, '10 am', 21)
  label(74, 157, 'Lunch here?', 26, route)
  return Y.encodeStateAsUpdate(doc)
}
