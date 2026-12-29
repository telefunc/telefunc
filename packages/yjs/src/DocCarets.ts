export { DocCarets }

import type { Caret } from './carets.js'
import type { DocPage } from './DocPage.js'

/** The carets in a doc as this server knows them: one per participant, who shows it at one page. */
class DocCarets {
  private readonly shown = new Map<string, Caret>()
  /** The pages here, by the participant whose caret they show. */
  private readonly pages = new Map<string, DocPage>()
  /** What changed since `takeChanges()`, and the part of it that other servers don't know. */
  private changed = new Map<string, Caret>()
  private untold = new Map<string, Caret>()

  /** `isInRoom`: of a participant who left it, nobody may take the caret away. */
  constructor(private readonly isInRoom: (me: string) => boolean) {}

  /** `page` shows the caret of a participant it holds, or takes it away. */
  setAt(page: DocPage, caret: Caret): void {
    const [me, , state] = caret
    if (state !== null) this.pages.set(me, page)
    else if (this.pages.get(me) === page) this.pages.delete(me)
    else return
    if (this.set(caret)) this.untold.set(me, caret)
  }

  /** What another server told. Returns whether it is new. */
  set(caret: Caret): boolean {
    const [me, clientID, state] = caret
    const [, shownClientID, shownState = null] = this.shown.get(me) ?? []
    if (state === shownState && (state === null || clientID === shownClientID)) return false
    if (state === null) this.shown.delete(me)
    else this.shown.set(me, caret)
    this.changed.set(me, caret)
    return true
  }

  /** The page has the doc open no more. */
  pageLeft(page: DocPage): void {
    for (const [me, at] of [...this.pages]) if (at === page) this.setAt(page, [me, 0, null])
  }

  /** What other servers took away meanwhile may have been missed: they tell again what they show. */
  forgetOthers(): void {
    for (const me of [...this.shown.keys()]) if (!this.pages.has(me)) this.set([me, 0, null])
  }

  takeChanges(): { changed: Caret[]; untold: Caret[] } {
    const { changed, untold } = this
    this.changed = new Map()
    this.untold = new Map()
    return { changed: [...changed.values()], untold: [...untold.values()] }
  }

  get all(): Caret[] {
    return [...this.shown.values()].filter(([me]) => this.isInRoom(me))
  }

  get ofPagesHere(): Caret[] {
    return this.all.filter(([me]) => this.pages.has(me))
  }

  /** Those of `carets` that `page` doesn't show itself. */
  forPage(page: DocPage, carets: Caret[]): Caret[] {
    return carets.filter(([me]) => this.pages.get(me) !== page)
  }
}
