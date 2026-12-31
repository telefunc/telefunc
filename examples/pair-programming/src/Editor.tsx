export { Editor }
export type { Diagnostic }

import { useEffect, useRef } from 'react'
import { closeBrackets, closeBracketsKeymap } from '@codemirror/autocomplete'
import { defaultKeymap, indentWithTab } from '@codemirror/commands'
import { javascript } from '@codemirror/lang-javascript'
import { bracketMatching, HighlightStyle, indentOnInput, syntaxHighlighting } from '@codemirror/language'
import { forEachDiagnostic, setDiagnosticsEffect, type Diagnostic } from '@codemirror/lint'
import { Compartment, EditorState, Prec, type Transaction } from '@codemirror/state'
import {
  drawSelection,
  EditorView,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
} from '@codemirror/view'
import { tags } from '@lezer/highlight'
import { yCollab, ySyncAnnotation, yUndoManagerKeymap } from 'y-codemirror.next'
import { UndoManager } from 'yjs'
import { LIMITS } from './limits'
import type { Problem } from './problems'
import type { Session } from './session'
import { codeOf } from './shared'

type Props = {
  session: Session
  problem: Problem
  /** The line to keep in view: that of the person this page follows. */
  leaderLine: number | undefined
  /** Where the caret goes next. */
  target: { index: number } | undefined
  onArrive: () => void
  onRun: () => void
  /** The person scrolls or writes. */
  onMove: () => void
  onDiagnostics: (diagnostics: Diagnostic[]) => void
}

const COLORS = HighlightStyle.define([
  { tag: [tags.keyword, tags.modifier, tags.operatorKeyword], color: 'var(--code-keyword)' },
  { tag: [tags.string, tags.regexp, tags.special(tags.string)], color: 'var(--code-string)' },
  { tag: [tags.number, tags.bool, tags.null], color: 'var(--code-number)' },
  { tag: [tags.typeName, tags.className], color: 'var(--code-type)' },
  { tag: tags.function(tags.variableName), color: 'var(--code-function)' },
  { tag: tags.function(tags.propertyName), color: 'var(--code-function)' },
  { tag: tags.comment, color: 'var(--code-comment)' },
])

const EXTENSIONS = [
  lineNumbers(),
  highlightActiveLine(),
  highlightActiveLineGutter(),
  drawSelection(),
  indentOnInput(),
  bracketMatching(),
  closeBrackets(),
  javascript({ typescript: true }),
  syntaxHighlighting(COLORS),
  keymap.of([...closeBracketsKeymap, ...yUndoManagerKeymap, ...defaultKeymap, indentWithTab]),
  EditorState.changeFilter.of(isAllowed),
]

/** Refuses what would make the code too long, except from others: the document has it already. */
function isAllowed(change: Transaction): boolean {
  const longest = Math.max(LIMITS.codeLength, change.startState.doc.length)
  return change.newDoc.length <= longest || change.annotation(ySyncAnnotation) !== undefined
}

/** Tells the others which line this page writes on. */
function shareLine(me: Session['me'], problemId: string) {
  return EditorView.updateListener.of(({ view, state }) => {
    const isPlaced = me.presence?.place?.problemId === problemId
    if (!view.hasFocus && !isPlaced) return
    const { number: line } = state.doc.lineAt(state.selection.main.head)
    me.setPresence({ place: { problemId, line } })
  })
}

/** The code of a problem, which everyone in the room edits, with their carets in it. */
function Editor({ session, problem, leaderLine, target, onArrive, onRun, onMove, onDiagnostics }: Props) {
  const { doc, me } = session
  const parent = useRef<HTMLDivElement>(null)
  const editor = useRef<EditorView>(null)
  const carets = useRef(new Compartment())
  // The editor stays as it is when these change
  const latest = useRef({ onArrive, onRun, onDiagnostics })
  latest.current = { onArrive, onRun, onDiagnostics }

  useEffect(() => {
    if (!parent.current) return
    const typescript = new Compartment()
    const run = () => {
      latest.current.onRun()
      return true
    }
    const view = new EditorView({
      parent: parent.current,
      doc: codeOf(doc, problem.id).toString(),
      extensions: [
        EditorView.lineWrapping,
        Prec.highest(keymap.of([{ key: 'Mod-Enter', run }])),
        EXTENSIONS,
        carets.current.of([]),
        typescript.of([]),
        EditorView.updateListener.of(({ state, transactions }) => {
          const effects = transactions.flatMap((transaction) => transaction.effects)
          if (!effects.some((effect) => effect.is(setDiagnosticsEffect))) return
          const diagnostics: Diagnostic[] = []
          forEachDiagnostic(state, (diagnostic, from, to) => diagnostics.push({ ...diagnostic, from, to }))
          latest.current.onDiagnostics(diagnostics)
        }),
        EditorView.contentAttributes.of({
          tabindex: '0',
          'aria-label': `Code for ${problem.title}`,
          'aria-description': 'To leave the editor, press Escape and then Tab.',
        }),
      ],
    })
    editor.current = view
    let isOpen = true
    async function addTypeScript() {
      const { typescriptFor } = await import('./typescript/typescript')
      const extension = await typescriptFor(problem.id)
      if (isOpen) view.dispatch({ effects: typescript.reconfigure(extension) })
    }
    void addTypeScript()
    return () => {
      isOpen = false
      view.destroy()
      latest.current.onDiagnostics([])
    }
  }, [problem])

  // The document stays the same after a lost connection, but `me` is another one
  useEffect(() => {
    const code = codeOf(doc, problem.id)
    const undoManager = new UndoManager(code)
    // Others see the name and color of `me.meta` at this caret
    const extension = [yCollab(code, doc.awareness(me), { undoManager }), shareLine(me, problem.id)]
    editor.current?.dispatch({ effects: carets.current.reconfigure(extension) })
    return () => {
      // CodeMirror keeps a plugin that's in both extensions, with the awareness it started with
      editor.current?.dispatch({ effects: carets.current.reconfigure([]) })
      undoManager.destroy()
    }
  }, [doc, me, problem])

  useEffect(() => {
    const view = editor.current
    if (!view || !leaderLine) return
    const { from } = view.state.doc.line(Math.min(leaderLine, view.state.doc.lines))
    view.dispatch({ effects: EditorView.scrollIntoView(from, { y: 'center' }) })
  }, [leaderLine, problem])

  useEffect(() => {
    const view = editor.current
    if (!view || !target) return
    // Someone may have shortened the code since
    const index = Math.min(target.index, view.state.doc.length)
    view.dispatch({ selection: { anchor: index }, effects: EditorView.scrollIntoView(index) })
    view.focus()
    latest.current.onArrive()
  }, [target])

  return <div className="h-full" ref={parent} onWheel={onMove} onTouchMove={onMove} onKeyDown={onMove} />
}
