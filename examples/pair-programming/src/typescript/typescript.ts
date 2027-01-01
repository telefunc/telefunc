export { typescriptFor }

import { autocompletion } from '@codemirror/autocomplete'
import type { Extension } from '@codemirror/state'
import {
  tsAutocompleteWorker,
  tsFacetWorker,
  tsHoverWorker,
  tsLinterWorker,
  tsSyncWorker,
} from '@valtown/codemirror-ts'
import type { WorkerShape } from '@valtown/codemirror-ts/worker'
import { wrap } from 'comlink'

const worker = wrap<WorkerShape>(new Worker(new URL('./worker.ts', import.meta.url), { type: 'module' }))
const ready = worker.initialize()

/** TypeScript's errors, types and completions for the code of a problem, once TypeScript has loaded. */
async function typescriptFor(problemId: string): Promise<Extension> {
  await ready
  return [
    tsFacetWorker.of({ worker, path: `/${problemId}.ts` }),
    tsSyncWorker(),
    tsLinterWorker(),
    tsHoverWorker(),
    autocompletion({ override: [tsAutocompleteWorker()] }),
  ]
}
