export { generateShield }
export { logResult }

// For ./generateShield.spec.ts
export { testGenerateShield }

import { Project, SourceFile, Type, TypeAliasDeclaration, getCompilerOptionsFromTsConfig, ts } from 'ts-morph'
import { toPathKey } from '../../../../utils/pathKey.js'
import { assert, assertUsage, assertWarning } from '../../../../utils/assert.js'
import { assertModuleScope } from '../../../../utils/assertModuleScope.js'
import { genRandomId } from '../../../../utils/genRandomId.js'
import { objectAssign } from '../../../../utils/objectAssign.js'
import { unique } from '../../../../utils/unique.js'
import { type ExportList, getExportList } from '../getExportList.js'
import { findTsConfig } from './findTsConfig.js'
import fs from 'node:fs'
import path from 'node:path'
import { createHash } from 'node:crypto'
import pc from '@brillout/picocolors'
import { fileURLToPath } from 'node:url'
const __dirname_ = path.dirname(fileURLToPath(import.meta.url))

/** The three code outputs shield generation emits per telefunction:
 *  - `Main`   — `__applyShield(fn, [...verifiers])` — arg-shape validator tuple.
 *  - `Return` — `__applyReturnShields(fn, { ... })` — data-flow shields for the return value.
 *  - `Args`   — `__applyArgumentShields(fn, { ... })` — data-flow shields for the arguments. */
const enum ShieldKind {
  Main = 'main',
  Return = 'return',
  Args = 'args',
}

/** One record per (telefunction, ShieldKind). `Main` is always logged; `Return`/`Args` only when
 *  the telefunction has corresponding sub-shield sites. `failed=true` means the emission couldn't
 *  be produced because a type expression didn't resolve to a literal. */
type GeneratedShield = {
  kind: ShieldKind
  telefuncFilePath: string
  telefunctionName: string
  failed: boolean
  project: Project & { tsConfigFilePath: null | string }
}

assertModuleScope('generateShield/generateShield.ts')
const generatedShields: GeneratedShield[] = []
let resultAlreadyLogged = false
const projects: Record<string, Project> = {}

// Per-file shield code cache populated by `runBatch`. Keyed by absolute
// telefunc file path. The cached `code` is the source the shield was
// generated against; we only return the cache hit when the incoming
// `telefuncFileCode` still matches it (so HMR-style edits in dev fall
// back to the per-file path automatically).
const shieldCache: Map<string, { code: string; shield: string }> = new Map()

// Promise-based dedupe so concurrent transform() calls collapse onto
// one batch per tsconfig. Vite fires transform handlers in parallel; the
// first telefunc file we see for a given tsconfig kicks off the batch,
// every subsequent one awaits the same in-flight promise.
const batchPromises: Map<string, Promise<void>> = new Map()

async function generateShield(
  telefuncFileCode: string,
  telefuncFilePath: string,
  appRootDir: string,
  exportList: ExportList,
): Promise<string> {
  // Fast path: this file was processed in a batch and its content
  // hasn't changed since.
  const cached = shieldCache.get(telefuncFilePath)
  if (cached && cached.code === telefuncFileCode) return cached.shield

  // Discover the tsconfig that owns this file (same logic the per-file
  // path would use). If we can resolve one, kick off (or await) a batch
  // for every telefunc file that tsconfig already loaded into the
  // project — this lets one TypeChecker handle them all instead of
  // each file paying the rebuild cost separately. Files that aren't
  // matched by any tsconfig (virtual / outside the project) skip the
  // batch and go straight to the per-file path.
  const tsConfigFilePath = findTsConfig(telefuncFilePath, appRootDir)
  if (tsConfigFilePath) {
    let p = batchPromises.get(tsConfigFilePath)
    if (!p) {
      p = runBatchForTsConfig(tsConfigFilePath)
      batchPromises.set(tsConfigFilePath, p)
    }
    await p
    const c2 = shieldCache.get(telefuncFilePath)
    if (c2 && c2.code === telefuncFileCode) return c2.shield
  }

  // Fallback: per-file path. Reached when (a) no tsconfig owns the
  // file, (b) the batch couldn't include the file (e.g. parse error in
  // its export list), or (c) the file content changed after the batch
  // ran (HMR / another plugin's transform output).
  const { project, shieldGenSource, shieldsEscapedName } = getProject(telefuncFilePath, telefuncFileCode, appRootDir)
  const shieldCode = generateShieldCode({
    project,
    shieldGenSource,
    telefuncFilePath,
    exportList,
    shieldsEscapedName,
  })
  return shieldCode
}

function ensureProject(tsConfigFilePath: string | null): Project {
  const key = tsConfigFilePath ?? '__no_tsconfig'
  if (projects[key]) return projects[key]!

  // When shield() generation fails, avoid showing unrelated errors in TypeScript diagnostics
  const tsConfigAddendum = { skipLibCheck: true }
  let project: Project
  if (!tsConfigFilePath) {
    project = projects[key] = new Project({
      compilerOptions: {
        ...tsConfigAddendum,
        // See assertUsage() comment
        strict: true,
      },
    })
  } else {
    project = projects[key] = new Project({
      tsConfigFilePath,
      // Add all project files, which is needed for picking up the Telefunc.Context value
      //  - What `Telefunc.Context` is, is explained at https://telefunc.com/getContext#typescript
      skipAddingFilesFromTsConfig: false,
      compilerOptions: {
        ...tsConfigAddendum,
      },
    })

    const compilerOptionsUser = getCompilerOptionsFromTsConfig(tsConfigFilePath)
    // We need `compilerOptions.strict` to avoid `TS2589: Type instantiation is excessively deep and possibly infinite.`
    assertUsage(
      compilerOptionsUser.options.strict === true,
      `Set \`compilerOptions.strict\` to \`true\` in ${tsConfigFilePath} (needed for shield() generation)`,
    )
  }

  const compilerOptionsResolved = project.compilerOptions.get()
  assert(compilerOptionsResolved.strict === true)
  assert(compilerOptionsResolved.skipLibCheck === true)

  // This source file is used for evaluating the template literal types' values
  project.addSourceFileAtPath(getTypeToShieldPath())

  return project
}

function getProject(telefuncFilePath: string, telefuncFileCode: string, appRootDir: string, isTest?: true) {
  const tsConfigFilePath = isTest ? null : findTsConfig(telefuncFilePath, appRootDir)
  const typeToShieldFilePath = getTypeToShieldPath()

  const project = ensureProject(tsConfigFilePath)
  objectAssign(project, { tsConfigFilePath })

  if (!tsConfigFilePath) {
    project.createSourceFile(
      telefuncFilePath,
      telefuncFileCode,
      // We need `overwrite` because `telefuncFilePath` already exists on the filesystem
      { overwrite: true },
    )
  }

  const shieldGenFilePath = path.join(
    path.dirname(telefuncFilePath),
    `__telefunc_shieldGen_${path.basename(telefuncFilePath)}`,
  )
  const shieldGenSource = project.createSourceFile(shieldGenFilePath, undefined, { overwrite: true })
  shieldGenSource.addImportDeclaration({
    moduleSpecifier: getImportPath(shieldGenFilePath, typeToShieldFilePath),
    namedImports: ['TypeToShield', 'ShieldStr', 'ShieldField'],
  })

  const telefuncFileSource = project.getSourceFile(telefuncFilePath)
  assertTelefuncFilesSource(telefuncFileSource, { project, telefuncFilePath, tsConfigFilePath, appRootDir })
  // The code written in the file at `telefuncFilePath` isn't always equal
  // to `telefuncFileCode` (e.g. another plugin may have transformed it
  // before us). Skip the write when it does match — `replaceWithText`
  // marks the source file dirty in the ts-morph Project, which forces
  // TypeScript to re-resolve every consumer's imports and rebuild the
  // TypeChecker on the next type query.
  if (telefuncFileSource.getFullText() !== telefuncFileCode) {
    telefuncFileSource.replaceWithText(telefuncFileCode)
  }

  const shieldsEscapedName = getShieldsEscapedName(project)

  return { project, shieldGenSource, shieldsEscapedName }
}

/** Escaped name of the `[TELEFUNC_SHIELDS]` symbol key, read off `_TelefuncShieldsKeyProbe`. */
function getShieldsEscapedName(project: Project): string {
  const probeProps = project
    .getSourceFileOrThrow(getTypeToShieldPath())
    .getTypeAliasOrThrow('_TelefuncShieldsKeyProbe')
    .getType()
    .getProperties()
  assert(probeProps.length === 1)
  const [probeProp] = probeProps
  assert(probeProp)
  return probeProp.getEscapedName()
}

function generateShieldCode({
  project,
  shieldGenSource,
  telefuncFilePath,
  exportList,
  shieldsEscapedName,
}: {
  project: Project & { tsConfigFilePath: null | string }
  shieldGenSource: SourceFile
  telefuncFilePath: string
  // All exports of `.telefunc.js` files must be functions, thus we generate a shield() for each export.
  // If an export isn't a function then the error message is a bit ugly: https://github.com/telefunc/telefunc/issues/142
  exportList: ExportList
  shieldsEscapedName: string
}): string {
  shieldGenSource.addImportDeclaration({
    moduleSpecifier: getTelefuncFileImportPath(telefuncFilePath),
    namedImports: exportList.map((e) => e.exportName),
  })

  // Aliases are batched so reads below amortize into a single typecheck — any `addTypeAlias`
  // invalidates ts-morph's cache. `@ts-ignore` silences TS6196 on these internal aliases (issue #229).
  for (const e of exportList) {
    addAlias(shieldGenSource, `${e.exportName}Shield`, `TypeToShield<typeof ${e.exportName}>`)
    addAlias(shieldGenSource, `${e.exportName}Ret`, `Awaited<ReturnType<typeof ${e.exportName}>>`)
    addAlias(shieldGenSource, `${e.exportName}Args`, `Parameters<typeof ${e.exportName}>`)
  }

  project.resolveSourceFileDependencies()
  assert(project.compilerOptions.get().strict === true)

  // Discover. Every kind (main / return / args) is walked independently — a failure on one has
  // no bearing on the others. Each ends up as its own record downstream.
  type Site = { segments: string[]; name: string; expr: string }
  type Discovered = {
    e: ExportList[number]
    mainShield: string | undefined
    returnSites: Site[]
    argumentSites: Site[]
  }
  const discovered: Discovered[] = []
  for (const e of exportList) {
    const mainShield = evalAlias(shieldGenSource, `${e.exportName}Shield`)
    if (mainShield === 'NON_FUNCTION_EXPORT') continue
    const retAlias = getAlias(shieldGenSource, `${e.exportName}Ret`)
    const argsAlias = getAlias(shieldGenSource, `${e.exportName}Args`)
    const returnSites: Site[] = []
    const argumentSites: Site[] = []
    walkSites(
      retAlias.getType(),
      `${e.exportName}Ret`,
      retAlias,
      'args',
      (t) => `TypeToShield<${t}>`,
      returnSites,
      shieldsEscapedName,
    )
    // The emitted shields always use array form (wrapped in `[...]`) so the runtime
    // `verifyOuter` only has to handle one shape.
    walkSites(
      argsAlias.getType(),
      `${e.exportName}Args`,
      argsAlias,
      'return',
      (t) => `\`[\${ShieldStr<Awaited<ReturnType<${t}>>>}]\``,
      argumentSites,
      shieldsEscapedName,
    )
    discovered.push({ e, mainShield, returnSites, argumentSites })
  }

  // Combined-literal alias per side. Each side resolves independently of the others (and of the
  // main shield) — no implicit failure chain.
  for (const d of discovered) {
    if (d.returnSites.length > 0) addAlias(shieldGenSource, `${d.e.exportName}SubRet`, subAlias(d.returnSites))
    if (d.argumentSites.length > 0) addAlias(shieldGenSource, `${d.e.exportName}SubArgs`, subAlias(d.argumentSites))
  }

  let shieldCode = [
    'import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";',
    'const __telefunc_t = __telefunc_shield.type;',
  ].join('\n')

  const processSide = (d: Discovered, sites: Site[], aliasSuffix: string, applyFn: string) => {
    if (sites.length === 0) return null
    const raw = evalAlias(shieldGenSource, `${d.e.exportName}${aliasSuffix}`)
    if (raw === undefined) return { code: '', failed: true }
    const values = raw.split(SHIELD_SEP)
    assert(
      values.length === sites.length,
      `${d.e.exportName}${aliasSuffix}: ${values.length} parts, expected ${sites.length}`,
    )
    const entries = formatEntries(sites, values)
    return { code: entries ? `\n${applyFn}(${d.e.localName}, { ${entries} });` : '', failed: false }
  }

  for (const d of discovered) {
    const common = { project, telefuncFilePath, telefunctionName: d.e.exportName }
    const ret = processSide(d, d.returnSites, 'SubRet', '__applyReturnShields')
    const args = processSide(d, d.argumentSites, 'SubArgs', '__applyArgumentShields')

    if (d.mainShield !== undefined) shieldCode += `\n__applyShield(${d.e.localName}, ${d.mainShield});`
    if (ret) shieldCode += ret.code
    if (args) shieldCode += args.code

    generatedShields.push({ ...common, kind: ShieldKind.Main, failed: d.mainShield === undefined })
    if (ret) generatedShields.push({ ...common, kind: ShieldKind.Return, failed: ret.failed })
    if (args) generatedShields.push({ ...common, kind: ShieldKind.Args, failed: args.failed })
  }

  shieldGenSource.delete()
  return shieldCode + '\n'
}

/** Combined template-literal alias body for one side's sites — values come back via `split(SHIELD_SEP)`. */
function subAlias(sites: readonly { expr: string }[]): string {
  return `\`${sites.map((s) => `\${${s.expr}}`).join(SHIELD_SEP)}\``
}

/** Internal alias — read via ts-morph at build time. `@ts-ignore` silences TS6196 (issue #229). */
function addAlias(source: SourceFile, name: string, type: string) {
  return source.addTypeAlias({
    name,
    type,
    leadingTrivia: '// @ts-ignore Internal — read at build time via ts-morph getLiteralValue()\n',
  })
}

function getAlias(source: SourceFile, name: string): TypeAliasDeclaration {
  const alias = source.getTypeAlias(name)
  assert(alias, `Type alias \`${name}\` not found.`)
  return alias
}

function evalAlias(source: SourceFile, name: string): string | undefined {
  const val = getAlias(source, name).getType().getLiteralValue()
  assert(val === undefined || typeof val === 'string', `Type alias \`${name}\` resolved to non-string literal.`)
  return val
}

/** Separator for the combined-literal trick — unicode PUA, never appears in shield output. */
const SHIELD_SEP = '\uE000'

/** Walk the structural composition of `type`, pushing one shield site per shielded value into `out`.
 *  Shielded: callables (`callableName` / `callableExpr`) and types declaring `[TELEFUNC_SHIELDS]`.
 *  Descends anonymous objects, mapped object types and tuples only; primitives, class instances, named types, and arrays
 *  terminate (no shields, no children worth inspecting). Uses `locationNode` to resolve generic
 *  parameters against their actual type arguments. */
function walkSites(
  type: Type,
  typeRef: string,
  locationNode: TypeAliasDeclaration,
  callableName: string,
  callableExpr: (typeRef: string) => string,
  out: { segments: string[]; name: string; expr: string }[],
  shieldsEscapedName: string,
): void {
  // The types on the current path: a self-referencing type stops there, siblings sharing a type are still walked
  const path = new Set<ts.Type>()
  walk(type, typeRef, [])

  function walk(type: Type, typeRef: string, segments: string[]): void {
    if (type.getCallSignatures().length > 0) {
      out.push({ segments, name: callableName, expr: callableExpr(typeRef) })
      return
    }
    const shieldsProp = type.getProperty(shieldsEscapedName)
    if (shieldsProp) {
      // Every entry gets a shield — no skips. `never`, `void`, `undefined` all map to concrete
      // runtime verifiers via `ShieldStr` (`__telefunc_t.never` rejects everything;
      // `__telefunc_t.const(undefined)` accepts only undefined). Skipping here would let a
      // non-TS client bypass the type contract for positions TypeScript marks uninhabited.
      for (const entry of shieldsProp.getTypeAtLocation(locationNode).getProperties()) {
        const name = entry.getName()
        out.push({ segments, name, expr: `\`[\${ShieldStr<ShieldField<${typeRef}, '${name}'>>}]\`` })
      }
      return
    }
    if (path.has(type.compilerType)) return
    path.add(type.compilerType)
    if (type.isTuple()) {
      type.getTupleElements().forEach((el, i) => walk(el, `${typeRef}[${i}]`, [...segments, String(i)]))
    } else if (
      type.isAnonymous() ||
      // A mapped type is what a `shield()` field map's argument type resolves to
      (type.getObjectFlags() & ts.ObjectFlags.Mapped) !== 0
    ) {
      for (const prop of type.getProperties()) {
        const name = prop.getName()
        walk(prop.getTypeAtLocation(locationNode), `${typeRef}[${JSON.stringify(name)}]`, [...segments, name])
      }
    }
    path.delete(type.compilerType)
  }
}

/** Group parallel `sites` + `values` by path-key, returning `"path": { name: value, ... }` fragments
 *  joined by `, `. Returns `null` if `sites` is empty (emit nothing). */
function formatEntries(
  sites: readonly { segments: string[]; name: string }[],
  values: readonly string[],
): string | null {
  if (sites.length === 0) return null
  const byKey = new Map<string, string[]>()
  for (let i = 0; i < sites.length; i++) {
    const { segments, name } = sites[i]!
    const key = toPathKey(segments)
    let entries = byKey.get(key)
    if (!entries) byKey.set(key, (entries = []))
    entries.push(`${name}: ${values[i]}`)
  }
  return Array.from(byKey, ([key, entries]) => `${JSON.stringify(key)}: { ${entries.join(', ')} }`).join(', ')
}

/**
 * Generate shield() code for every `*.telefunc.ts` already loaded into
 * the ts-morph Project for `tsConfigFilePath`, in a single pass that
 * reuses one TypeChecker.
 *
 * Why this exists
 * ---------------
 * The per-file path mutates the Project on every shield call (it adds
 * a fresh `__telefunc_shieldGen_<file>.ts` per call). Each Project
 * mutation invalidates the TypeScript Program, and TypeScript builds a
 * brand-new TypeChecker for each new Program — there is no incremental
 * TypeChecker API. Instrumented timings on a 456-telefunc-file app
 * show ~1.3s per file, every file, with the floor never dropping —
 * each fresh checker has to walk the type graph for `typeof <fn>`
 * from scratch. Projected wall time was ~10 minutes.
 *
 * What this does instead
 * ----------------------
 * Build ONE aggregate `__telefunc_shieldGen_BATCH.ts` containing
 * renaming-aliased imports (`import { foo as foo__<tag> } from '…'`)
 * and uniquely-named type aliases for every export of every telefunc
 * file the project already knows about, then call
 * `getType().getLiteralValue()` for every alias. The first call
 * triggers ONE program build + ONE TypeChecker; subsequent reads make
 * no AST mutations, so the same checker is reused and its internal
 * type cache warms up across files instead of being thrown away.
 * Sub-shield aliases are added in a second round for all files at once,
 * so the batch costs two checkers total regardless of file count.
 *
 * Discovery uses `project.getSourceFiles()` — the ts-morph Project is
 * the authority on which files belong to this tsconfig (its `include`
 * already matched them). No filesystem glob, no `appRootDir` heuristic,
 * and naturally supports per-tsconfig batches in repos that route
 * different telefunc files to different tsconfigs via project
 * references.
 *
 * Files we couldn't include here (not in the project, parse error,
 * etc.) get no cache entry and fall back to the per-file path inside
 * `generateShield`.
 */
async function runBatchForTsConfig(tsConfigFilePath: string): Promise<void> {
  const debug = process.env.TELEFUNC_SHIELD_DEBUG
  const _t0 = Date.now()
  const project = ensureProject(tsConfigFilePath) as Project & { tsConfigFilePath: null | string }
  objectAssign(project, { tsConfigFilePath })

  const telefuncSources = project
    .getSourceFiles()
    .filter((sf) => sf.getFilePath().endsWith('.telefunc.ts'))
  if (telefuncSources.length === 0) return
  if (debug) {
    process.stderr.write(
      `[telefunc] batch start: tsconfig=${tsConfigFilePath} telefuncFiles=${telefuncSources.length}\n`,
    )
  }

  const aggFilePath = path.join(getFilesystemRoot(), '__telefunc_shieldGen_BATCH.ts')
  const aggSource = project.createSourceFile(aggFilePath, undefined, { overwrite: true })

  aggSource.addImportDeclaration({
    moduleSpecifier: getImportPath(aggFilePath, getTypeToShieldPath()),
    namedImports: ['TypeToShield', 'ShieldStr', 'ShieldField'],
  })

  type FilePlan = {
    filePath: string
    code: string
    exportList: ExportList
    fileTag: string
  }
  const plans: FilePlan[] = []

  for (const sf of telefuncSources) {
    const filePath = sf.getFilePath()
    const code = sf.getFullText()
    let exportList: ExportList
    try {
      exportList = await getExportList(code, filePath)
    } catch {
      // Parse error — leave to per-file path so the user gets the
      // original error message.
      continue
    }
    if (exportList.length === 0) continue

    // Tag is derived from the file path so identical export names
    // across files (very common: `useFoo`, `getX`) don't collide.
    const fileTag = makeFileTag(filePath)
    aggSource.addImportDeclaration({
      moduleSpecifier: getImportPath(aggFilePath, filePath).replace(/\.ts$/, ''),
      namedImports: exportList.map((e) => ({
        name: e.exportName,
        alias: `${e.exportName}__${fileTag}`,
      })),
    })
    for (const e of exportList) {
      const fn = `${e.exportName}__${fileTag}`
      addAlias(aggSource, `${fn}Shield`, `TypeToShield<typeof ${fn}>`)
      addAlias(aggSource, `${fn}Ret`, `Awaited<ReturnType<typeof ${fn}>>`)
      addAlias(aggSource, `${fn}Args`, `Parameters<typeof ${fn}>`)
    }
    plans.push({ filePath, code, exportList, fileTag })
  }

  // One walk for the whole batch. After this, no AST mutations happen
  // until the discover loop below finishes — so all the type reads share
  // the same TypeChecker.
  project.resolveSourceFileDependencies()
  assert(project.compilerOptions.get().strict === true)

  const shieldsEscapedName = getShieldsEscapedName(project)

  type Site = { segments: string[]; name: string; expr: string }
  type Discovered = {
    e: ExportList[number]
    fn: string
    mainShield: string | undefined
    returnSites: Site[]
    argumentSites: Site[]
  }
  const discoveredByFile: { plan: FilePlan; discovered: Discovered[] }[] = []
  for (const plan of plans) {
    const discovered: Discovered[] = []
    for (const e of plan.exportList) {
      const fn = `${e.exportName}__${plan.fileTag}`
      const mainShield = evalAlias(aggSource, `${fn}Shield`)
      if (mainShield === 'NON_FUNCTION_EXPORT') continue
      const retAlias = getAlias(aggSource, `${fn}Ret`)
      const argsAlias = getAlias(aggSource, `${fn}Args`)
      const returnSites: Site[] = []
      const argumentSites: Site[] = []
      walkSites(
        retAlias.getType(),
        `${fn}Ret`,
        retAlias,
        'args',
        (t) => `TypeToShield<${t}>`,
        returnSites,
        shieldsEscapedName,
      )
      walkSites(
        argsAlias.getType(),
        `${fn}Args`,
        argsAlias,
        'return',
        (t) => `\`[\${ShieldStr<Awaited<ReturnType<${t}>>>}]\``,
        argumentSites,
        shieldsEscapedName,
      )
      discovered.push({ e, fn, mainShield, returnSites, argumentSites })
    }
    discoveredByFile.push({ plan, discovered })
  }

  // Second mutation round, shared by every file in the batch.
  for (const { discovered } of discoveredByFile) {
    for (const d of discovered) {
      if (d.returnSites.length > 0) addAlias(aggSource, `${d.fn}SubRet`, subAlias(d.returnSites))
      if (d.argumentSites.length > 0) addAlias(aggSource, `${d.fn}SubArgs`, subAlias(d.argumentSites))
    }
  }

  const processSide = (d: Discovered, sites: Site[], aliasSuffix: string, applyFn: string, fnRef: string) => {
    if (sites.length === 0) return null
    const raw = evalAlias(aggSource, `${d.fn}${aliasSuffix}`)
    if (raw === undefined) return { code: '', failed: true }
    const values = raw.split(SHIELD_SEP)
    assert(values.length === sites.length, `${d.fn}${aliasSuffix}: ${values.length} parts, expected ${sites.length}`)
    const entries = formatEntries(sites, values)
    return { code: entries ? `\n${applyFn}(${fnRef}, { ${entries} });` : '', failed: false }
  }

  for (const { plan, discovered } of discoveredByFile) {
    let shieldCode = [
      'import { shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";',
      'const __telefunc_t = __telefunc_shield.type;',
    ].join('\n')

    for (const d of discovered) {
      const fnRef = d.e.localName || d.e.exportName
      const common = { project, telefuncFilePath: plan.filePath, telefunctionName: d.e.exportName }
      const ret = processSide(d, d.returnSites, 'SubRet', '__applyReturnShields', fnRef)
      const args = processSide(d, d.argumentSites, 'SubArgs', '__applyArgumentShields', fnRef)

      if (d.mainShield !== undefined)
        shieldCode += `\n__telefunc_shield(${fnRef}, ${d.mainShield}, { __autoGenerated: true });`
      if (ret) shieldCode += ret.code
      if (args) shieldCode += args.code

      generatedShields.push({ ...common, kind: ShieldKind.Main, failed: d.mainShield === undefined })
      if (ret) generatedShields.push({ ...common, kind: ShieldKind.Return, failed: ret.failed })
      if (args) generatedShields.push({ ...common, kind: ShieldKind.Args, failed: args.failed })
    }
    shieldCode += '\n'
    shieldCache.set(plan.filePath, { code: plan.code, shield: shieldCode })
  }

  // Drop the aggregate. Any later per-file fallback gets a clean slate
  // (no leftover aliased imports referencing files that may have been
  // edited since the batch ran).
  aggSource.delete()

  if (debug) {
    process.stderr.write(
      `[telefunc] batch done: tsconfig=${tsConfigFilePath} ` +
        `cached=${shieldCache.size} elapsedMs=${Date.now() - _t0}\n`,
    )
  }
}

function makeFileTag(filePath: string): string {
  return createHash('sha256').update(filePath).digest('hex').slice(0, 8)
}

async function testGenerateShield(telefuncFileCode: string): Promise<string> {
  const telefuncFilePath = path.join(__dirname_, `virtual-${genRandomId()}.telefunc.ts`)
  const { project, shieldGenSource, shieldsEscapedName } = getProject(
    telefuncFilePath,
    telefuncFileCode,
    '/fake-user-root-dir/',
    true,
  )
  objectAssign(project, { tsConfigFilePath: null })
  const exportList = await getExportList(telefuncFileCode, telefuncFilePath)
  const shieldCode = generateShieldCode({
    project,
    shieldGenSource,
    telefuncFilePath,
    exportList,
    shieldsEscapedName,
  })
  return shieldCode
}

function getImportPath(importer: string, importedFile: string) {
  let importPath = path.relative(path.dirname(importer), importedFile)
  importPath = toImport(importPath)
  return importPath
}

function getTelefuncFileImportPath(telefuncFilePath: string) {
  let importPath = path.basename(telefuncFilePath)
  importPath = toImport(importPath)
  return importPath
}

function toImport(importPath: string) {
  assert(importPath.endsWith('.ts'))
  importPath = importPath.slice(0, -1 * '.ts'.length)
  if (process.platform === 'win32') {
    importPath = importPath.split('\\').join('/')
  }
  return `./${importPath}`
}

function logResult(appRootDir: string, logSuccessPrefix: string, logIntro: null | string) {
  // `generatedShields` is empty for JavaScript users
  if (generatedShields.length === 0) return
  if (resultAlreadyLogged) {
    assert(generatedShields.length === 0)
    return
  }
  if (logIntro) console.log(logIntro)
  printSuccesses(appRootDir, logSuccessPrefix)
  printFailures(appRootDir)
  printSubShieldFailures(appRootDir)
  resultAlreadyLogged = true
  generatedShields.length = 0
}

function printFailures(appRootDir: string) {
  const failures = generatedShields.filter((s) => s.kind === ShieldKind.Main && s.failed)
  const projects = unique(failures.map((f) => f.project))

  let hasTypeScriptErrors = false
  projects.forEach((project) => {
    const diagnostics = project.getPreEmitDiagnostics()
    if (diagnostics.length > 0) {
      hasTypeScriptErrors = true
      if (project.tsConfigFilePath) {
        console.log(`TypeScript project ${pc.bold(project.tsConfigFilePath)} errors:`)
      } else {
        console.log(`TypeScript errors:`)
      }
      console.log(project.formatDiagnosticsWithColorAndContext(diagnostics))
    }
  })

  assertWarning(
    failures.length === 0,
    [
      'Failed to generate shield() for telefunction',
      failures.length === 1 ? '' : 's',
      ' ',
      formatGeneratedShields(failures, appRootDir),
      '.',
      !hasTypeScriptErrors
        ? ''
        : ' TypeScript errors (printed above) can be problematic for shield() generation. Fix your TypeScript errors and try again.',
      ' See https://telefunc.com/shield#typescript-automatic for more information.',
    ].join(''),
    { onlyOnce: true },
  )
}

function printSubShieldFailures(appRootDir: string) {
  const failures = generatedShields.filter((s) => s.kind !== ShieldKind.Main && s.failed)
  assertWarning(
    failures.length === 0,
    [
      'Main shield() succeeded but sub-shields (return/args data-flow shields) could not be fully generated for telefunction',
      failures.length === 1 ? '' : 's',
      ' ',
      formatGeneratedShields(failures, appRootDir),
      '.',
      ' Arg-shape validation still works; only nested data-flow validation is missing.',
      ' See https://telefunc.com/shield#typescript-automatic for more information.',
    ].join(''),
    { onlyOnce: true },
  )
}

function printSuccesses(appRootDir: string, logSuccessPrefix: string) {
  const successes = generatedShields.filter((s) => s.kind === ShieldKind.Main && !s.failed)
  if (successes.length > 0) {
    console.log(
      [
        logSuccessPrefix,
        `shield() generated for the telefunction${generatedShields.length === 1 ? '' : 's'}`,
        formatGeneratedShields(successes, appRootDir),
      ].join(' '),
    )
  }
}

function formatGeneratedShields(generatedShields: GeneratedShield[], appRootDir: string) {
  return formatList(
    generatedShields.map(({ telefunctionName, telefuncFilePath }) => {
      telefuncFilePath = path.relative(appRootDir, telefuncFilePath)
      return `${telefunctionName}() (${telefuncFilePath})`
    }),
  )
}

function formatList(list: string[]): string {
  return new Intl.ListFormat('en').format(list)
}

let typeToShieldFilePath: string | undefined
function getTypeToShieldPath() {
  if (!typeToShieldFilePath) {
    try {
      typeToShieldFilePath = fs.realpathSync(`${__dirname_}/TypeToShield.d.ts`)
    } catch {
      typeToShieldFilePath = fs.realpathSync(`${__dirname_}/TypeToShield.ts`)
    }
    assert(fs.readFileSync(typeToShieldFilePath, 'utf8').includes('SimpleType'))
  }
  assert(typeToShieldFilePath)
  return typeToShieldFilePath
}

function getFilesystemRoot(): string {
  if (process.platform !== 'win32') {
    return '/'
  }
  const fsRoot = process.cwd().split(path.sep)[0]
  assert(fsRoot)
  return fsRoot
}

function assertTelefuncFilesSource(
  telefuncFileSource: SourceFile | undefined,
  {
    telefuncFilePath,
    project,
    tsConfigFilePath,
    appRootDir,
  }: {
    telefuncFilePath: string
    project: Project
    tsConfigFilePath: string | null
    appRootDir: string
  },
): asserts telefuncFileSource is SourceFile {
  if (telefuncFileSource) {
    return
  }

  const sourceFiles: string[] = project.getSourceFiles().map(
    (sourceFile) =>
      // @ts-expect-error
      sourceFile._compilerNode.fileName,
  )
  if (tsConfigFilePath) {
    const userTsFiles = sourceFiles.filter((filePath) => !filePath.includes('__telefunc_'))
    const msg1 = `The TypeScript configuration ${tsConfigFilePath} doesn't seem to include`
    const msg2 = `Make sure to configure the ${pc.cyan('include')} and ${pc.cyan('exclude')} (or ${pc.cyan(
      'files',
    )}) options of that tsconfig.json` as const
    if (userTsFiles.length === 0) {
      assertUsage(
        false,
        [`${msg1} any file (i.e. it includes 0 files).`, `${msg2} to match at least one file.`].join(' '),
      )
    } else {
      assertUsage(
        false,
        [
          `${msg1} the ${telefuncFilePath} file.`,
          `${msg2} to match the ${telefuncFilePath} file.`,
          `It currently matches the following files:\n${userTsFiles.map((f) => `  ${f}`).join('\n')}`,
        ].join(' '),
      )
    }
  } else {
    const debugInfo = JSON.stringify(
      {
        telefuncFilePath,
        sourceFiles,
        tsConfigFilePath,
        appRootDir,
      },
      null,
      2,
    )
    assert(false, debugInfo)
  }
}
