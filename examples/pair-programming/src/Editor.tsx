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
import { caretIndex } from './hooks'
import { LIMITS } from './limits'
import type { Member } from './member'
import type { Problem } from './problems'
import type { Session } from './session'
import { codeOf } from './shared'

type Props = {
  session: Session
  problem: Problem
  /** Whose caret stays in view. */
  leader: Member | undefined
  /** Where the caret goes, when it changes. */
  target: { index: number } | undefined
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

function show(editor: EditorView | null, text: string): void {
  if (!editor || editor.state.doc.toString() === text) return
  const everything = { from: 0, to: editor.state.doc.length }
  editor.dispatch({ changes: { ...everything, insert: text }, filter: false })
}

/** The code of a problem, which everyone in the room edits, with their carets in it. */
function Editor({ session, problem, leader, target, onRun, onMove, onDiagnostics }: Props) {
  const { doc, me } = session
  const parent = useRef<HTMLDivElement>(null)
  const editor = useRef<EditorView>(null)
  const carets = useRef(new Compartment())
  // The editor stays as it is when these change
  const latest = useRef({ onRun, onDiagnostics })
  latest.current = { onRun, onDiagnostics }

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

  // Each new connection brings another `me`, and each break another `doc`, in which others may have written
  useEffect(() => {
    const code = codeOf(doc, problem.id)
    show(editor.current, code.toString())
    const awareness = me.awareness(doc)
    awareness.setLocalStateField('user', me.meta)
    const undoManager = new UndoManager(code)
    const extension = yCollab(code, awareness, { undoManager })
    editor.current?.dispatch({ effects: carets.current.reconfigure(extension) })
    return () => {
      // CodeMirror keeps a plugin that's in both extensions, with the `doc` it started with
      editor.current?.dispatch({ effects: carets.current.reconfigure([]) })
      undoManager.destroy()
    }
  }, [doc, me, problem])

  useEffect(() => {
    if (!leader) return
    const awareness = me.awareness(doc)
    function follow() {
      if (!leader) return
      const index = caretIndex(session, leader, problem.id)
      if (index === undefined) return
      editor.current?.dispatch({ effects: EditorView.scrollIntoView(index, { y: 'center' }) })
    }
    follow()
    awareness.on('change', follow)
    return () => awareness.off('change', follow)
  }, [session, leader, problem])

  useEffect(() => {
    if (!target) return
    const { index } = target
    editor.current?.dispatch({ selection: { anchor: index }, effects: EditorView.scrollIntoView(index) })
    editor.current?.focus()
  }, [target])

  return <div className="h-full" ref={parent} onWheel={onMove} onTouchMove={onMove} onKeyDown={onMove} />
}
