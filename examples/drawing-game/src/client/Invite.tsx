import { UserPlus } from 'lucide-react'
import { type FocusEvent, useState } from 'react'
import { Button } from './ui/button'
import { Input } from './ui/input'
import { Popover, PopoverContent, PopoverDescription, PopoverTitle, PopoverTrigger } from './ui/popover'

/** Copies the link of this game, and shows it as a QR code for a phone nearby. */
export default function Invite() {
  const [title, setTitle] = useState('')
  const [code, setCode] = useState('')
  const link = new URL(location.href)
  link.searchParams.delete('theme')

  async function invite(isOpen: boolean) {
    if (!isOpen) return
    setTitle('Invite a friend')
    if (await copy(link.href)) setTitle('Link copied')
    const { renderSVG } = await import('uqr')
    setCode(`data:image/svg+xml,${encodeURIComponent(renderSVG(link.href, { border: 0 }))}`)
  }

  return (
    <Popover onOpenChange={invite}>
      <PopoverTrigger
        render={
          <Button size="lg" className="max-md:size-11 max-md:p-0" aria-label="Invite friends">
            <UserPlus aria-hidden /> <span className="max-md:hidden">Invite friends</span>
          </Button>
        }
      />
      <PopoverContent className="grid w-72 gap-3">
        <PopoverTitle role="status">{title}</PopoverTitle>
        <PopoverDescription>Send it to a friend, or scan this with a phone.</PopoverDescription>
        <div className="aspect-square rounded-2xl bg-white p-4">
          {code && <img src={code} alt="QR code with the link to this game" className="size-full" />}
        </div>
        <Input readOnly value={link.href} aria-label="Link to this game" onFocus={selectAll} />
      </PopoverContent>
    </Popover>
  )
}

function selectAll({ target }: FocusEvent<HTMLInputElement>) {
  target.select()
}

/** Within a frame, the clipboard is there only if the page around it allows that. */
async function copy(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text)
    return true
  } catch {
    return false
  }
}
