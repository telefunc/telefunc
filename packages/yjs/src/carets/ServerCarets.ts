export { ServerCarets }

import type { ConnectedPage } from '../server/ConnectedPage.js'
import type { Caret } from './carets.js'

/** The carets in a doc as this server knows them: one per participant, who shows it at one page. */
class ServerCarets {
  private readonly shown = new Map<string, Caret>()
  /** The pages here, by the participant whose caret they show. */
  private readonly pages = new Map<string, ConnectedPage>()
  /** What changed since `takeChanges()`, and the part of it that other servers don't know. */
  private changed = new Map<string, Caret>()
  private untold = new Map<string, Caret>()

  /** `page` shows the caret of a participant it holds, or takes it away. */
  setAt(page: ConnectedPage, caret: Caret): void {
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
  pageLeft(page: ConnectedPage): void {
    for (const [me, at] of [...this.pages]) if (at === page) this.setAt(page, [me, 0, null])
  }

  /** What other servers took away meanwhile may have been missed: they tell again what they show. */
  forgetOthers(): void {
    for (const me of [...this.shown.keys()]) if (!this.pages.has(me)) this.set([me, 0, null])
  }

  /** Someone joined, or has another `meta`. */
  namesChanged(): void {
    for (const [me, caret] of this.shown) this.changed.set(me, caret)
  }

  takeChanges(): { changed: Caret[]; untold: Caret[] } {
    const { changed, untold } = this
    this.changed = new Map()
    this.untold = new Map()
    return { changed: [...changed.values()], untold: [...untold.values()] }
  }

  get all(): Caret[] {
    return [...this.shown.values()]
  }

  get ofPagesHere(): Caret[] {
    return this.all.filter(([me]) => this.pages.has(me))
  }

  /** Those of `carets` that `page` doesn't show itself. */
  forPage(page: ConnectedPage, carets: Caret[]): Caret[] {
    return carets.filter(([me]) => this.pages.get(me) !== page)
  }
}
