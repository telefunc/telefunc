import { PaintBucket, Trash2, Undo2 } from 'lucide-react'
import { COLORS, SIZES } from '../shared'
import type { GameClient } from './GameClient'
import type { Tool } from './tool'
import { Button } from './ui/button'
import { ToggleGroup, ToggleGroupItem } from './ui/toggle-group'
import { Hint, TooltipProvider } from './ui/tooltip'

const BUCKET = 'bucket'

type Props = { client: GameClient; tool: Tool; onPick: (tool: Tool) => void }

export default function Tools({ client, tool, onPick }: Props) {
  const clear = () => client.draw({ type: 'clear' })
  let picked = String(tool.size)
  if (tool.type === 'bucket') picked = BUCKET
  const pickTool = ([value]: string[]) => {
    if (value === BUCKET) onPick({ ...tool, type: 'bucket' })
    else if (value) onPick({ ...tool, type: 'pen', size: Number(value) })
  }
  const pickColor = ([value]: string[]) => {
    if (value) onPick({ ...tool, color: Number(value) })
  }
  return (
    <TooltipProvider delay={400}>
      <div className="flex w-full flex-col gap-2 lg:w-auto lg:flex-row lg:items-center lg:gap-3">
        <ToggleGroup
          aria-label="Color"
          className="grid grid-cols-6 gap-1.5 md:gap-1"
          value={[String(tool.color)]}
          onValueChange={pickColor}
        >
          {COLORS.map(({ name, value }, color) => (
            <ToggleGroupItem key={name} value={String(color)} className="swatch" aria-label={name}>
              <span style={{ background: value }} />
            </ToggleGroupItem>
          ))}
        </ToggleGroup>
        <div className="flex items-center justify-between gap-1">
          <ToggleGroup aria-label="Tool" className="gap-1" value={[picked]} onValueChange={pickTool}>
            {[4, 9, 14, 19].map((dot, i) => (
              <Hint key={dot} label={`Pen ${i + 1} of ${SIZES.length}`}>
                <ToggleGroupItem value={String(i)} className="tool">
                  <span className="rounded-full bg-current" style={{ width: dot, height: dot }} />
                </ToggleGroupItem>
              </Hint>
            ))}
            <Hint label="Fill an area">
              <ToggleGroupItem value={BUCKET} className="tool">
                <PaintBucket />
              </ToggleGroupItem>
            </Hint>
          </ToggleGroup>
          <Hint label="Undo">
            <Button variant="ghost" size="icon" className="size-10 max-sm:size-11" onClick={() => client.undo()}>
              <Undo2 />
            </Button>
          </Hint>
          <Hint label="Clear">
            <Button variant="ghost" size="icon" className="size-10 max-sm:size-11" onClick={clear}>
              <Trash2 />
            </Button>
          </Hint>
        </div>
      </div>
    </TooltipProvider>
  )
}
