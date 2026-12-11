export { generateShield }
export { logResult }

// For ./generateShield.spec.ts
export { testGenerateShield }
export { testGenerateShieldsForFiles }
export { getImportPath as testGetImportPath }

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
const projects: Record<string, Project & { tsConfigFilePath: null | string }> = {}

// Cache populated by both the batch path and the per-file fallback.
// Keyed by absolute module id. An entry is fresh while its `code` matches
// the incoming source, it was generated under the tsconfig that owns the
// file, and its project has had no telefunc file rewritten since
// (`generation`), because a rewrite can change the types another file imports.
type CachedShield = {
  code: string
  tsConfigFilePath: string | null
  project: Project
  generation: number
} & ShieldResult
const shieldCache: Map<string, CachedShield> = new Map()

// Per project, bumped whenever a telefunc file's text in it changes.
const projectGenerations: WeakMap<Project, number> = new WeakMap()

function getGeneration(project: Project): number {
  return projectGenerations.get(project) ?? 0
}

function setTelefuncFileText(project: Project, sourceFile: SourceFile, code: string) {
  // `replaceWithText` invalidates the Program and forces a fresh TypeChecker.
  if (sourceFile.getFullText() === code) return
  sourceFile.replaceWithText(code)
  projectGenerations.set(project, getGeneration(project) + 1)
}

function cacheShield(
  filePath: string,
  code: string,
  project: Project & { tsConfigFilePath: null | string },
  result: ShieldResult,
) {
  const { tsConfigFilePath } = project
  shieldCache.set(filePath, { code, tsConfigFilePath, project, generation: getGeneration(project), ...result })
}

// `records` are pushed to `generatedShields` only when the shield is served.
// A batch result that goes unused (stale `code`) must not report its failures.
type ShieldResult = { shield: string; records: GeneratedShield[] }

function serveShield(result: ShieldResult): string {
  generatedShields.push(...result.records)
  return result.shield
}

// A batch caches every telefunc file its tsconfig includes, which can be a
// file that a referenced tsconfig owns. Such an entry is not served.
function getFreshShield(
  telefuncFilePath: string,
  telefuncFileCode: string,
  tsConfigFilePath: string | null,
): ShieldResult | undefined {
  const cached = shieldCache.get(telefuncFilePath)
  if (
    cached?.code !== telefuncFileCode ||
    cached.tsConfigFilePath !== tsConfigFilePath ||
    cached.generation !== getGeneration(cached.project)
  )
    return undefined
  return cached
}

// One in-flight batch per tsconfig. Concurrent transform() calls collapse onto it.
const batchPromises: Map<string, Promise<void>> = new Map()

async function generateShield(
  telefuncFileCode: string,
  telefuncFilePath: string,
  appRootDir: string,
  exportList: ExportList,
  extensionImports: string[],
): Promise<string> {
  const tsConfigFilePath = findTsConfig(telefuncFilePath, appRootDir)
  const cached = getFreshShield(telefuncFilePath, telefuncFileCode, tsConfigFilePath)
  if (cached) return serveShield(cached)

  if (tsConfigFilePath) {
    await getOrStartBatch(tsConfigFilePath, extensionImports)
    const fresh = getFreshShield(telefuncFilePath, telefuncFileCode, tsConfigFilePath)
    if (fresh) return serveShield(fresh)
    if (process.env.TELEFUNC_SHIELD_DEBUG) {
      // Common cause: an upstream plugin transformed the file before
      // telefunc, so the batch's on-disk read doesn't match this code.
      process.stderr.write(`[telefunc] cache miss after batch: file=${telefuncFilePath} — falling back to per-file\n`)
    }
  }

  // Per-file fallback: no tsconfig, batch skipped this file (parse
  // error in its export list), or content changed after the batch ran.
  const project = ensureProjectHasFile(telefuncFilePath, telefuncFileCode, appRootDir)
  const result = generateShieldPerFile(project, telefuncFileCode, telefuncFilePath, exportList)
  cacheShield(telefuncFilePath, telefuncFileCode, project, result)
  return serveShield(result)
}

// A failed batch caches nothing, so every file falls back to the per-file
// path, which raises the error only for the file that causes it. Project
// setup errors (e.g. missing `strict`) concern every file, so they are thrown.
function getOrStartBatch(tsConfigFilePath: string, extensionImports: string[]): Promise<void> {
  let p = batchPromises.get(tsConfigFilePath)
  if (!p) {
    const project = ensureProject(tsConfigFilePath)
    p = runBatchForTsConfig(project, extensionImports).catch((err: unknown) => {
      if (process.env.TELEFUNC_SHIELD_DEBUG) {
        process.stderr.write(`[telefunc] batch failed: tsconfig=${tsConfigFilePath} — falling back to per-file\n`)
        process.stderr.write(`${err instanceof Error ? err.stack : String(err)}\n`)
      }
    })
    batchPromises.set(tsConfigFilePath, p)
  }
  return p
}

function generateShieldPerFile(
  project: Project & { tsConfigFilePath: null | string },
  telefuncFileCode: string,
  telefuncFilePath: string,
  exportList: ExportList,
): ShieldResult {
  const shields = generateShieldsForFiles(project, [{ filePath: telefuncFilePath, code: telefuncFileCode, exportList }])
  const result = shields.get(telefuncFilePath)
  assert(result !== undefined)
  return result
}

function ensureProject(tsConfigFilePath: string | null): Project & { tsConfigFilePath: null | string } {
  const key = tsConfigFilePath ?? '__no_tsconfig'
  const existing = projects[key]
  if (existing) return existing

  // When shield() generation fails, avoid showing unrelated errors in TypeScript diagnostics
  const tsConfigAddendum = { skipLibCheck: true }
  let project: Project
  if (!tsConfigFilePath) {
    project = new Project({
      compilerOptions: {
        ...tsConfigAddendum,
        // See assertUsage() comment
        strict: true,
      },
    })
  } else {
    project = new Project({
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

  // Stored only once valid, so a failed setup is retried and fails the same way.
  objectAssign(project, { tsConfigFilePath })
  projects[key] = project
  return project
}

function ensureProjectHasFile(
  telefuncFilePath: string,
  telefuncFileCode: string,
  appRootDir: string,
  isTest?: true,
): Project & { tsConfigFilePath: null | string } {
  const tsConfigFilePath = isTest ? null : findTsConfig(telefuncFilePath, appRootDir)

  const project = ensureProject(tsConfigFilePath)

  if (!tsConfigFilePath && !project.getSourceFile(telefuncFilePath)) {
    // We need `overwrite` because `telefuncFilePath` already exists on the filesystem
    project.createSourceFile(telefuncFilePath, telefuncFileCode, { overwrite: true })
    projectGenerations.set(project, getGeneration(project) + 1)
  }

  const telefuncFileSource = project.getSourceFile(telefuncFilePath)
  assertTelefuncFilesSource(telefuncFileSource, { project, telefuncFilePath, tsConfigFilePath, appRootDir })
  setTelefuncFileText(project, telefuncFileSource, telefuncFileCode)

  return project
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

type ShieldFileInput = { filePath: string; code: string; exportList: ExportList }

// Pure-ish primitive: given a project with the listed files already loaded
// and an explicit (filePath, code, exportList) for each, generate shield
// code for every file in one pass that shares a single TypeChecker.
//
// Both the per-tsconfig batch and the per-file fallback flow through here;
// callers decide *which* files to process and pass a precomputed exportList
// so parse-error handling is the caller's policy choice.
//
// Sub-shield aliases depend on the first round's reads, so they are added in
// a second round for every file at once: two checkers per call, not per file.
function generateShieldsForFiles(
  project: Project & { tsConfigFilePath: null | string },
  files: ShieldFileInput[],
): Map<string, ShieldResult> {
  // Use a unique aggregate filename per call so concurrent invocations on
  // the same project (e.g. parallel per-file fallbacks) don't collide.
  // The aggregate sits at the analyzed files' root so its relative imports
  // stay on their drive (or UNC share) on Windows.
  assert(files[0])
  const aggFilePath = path.join(path.parse(files[0].filePath).root, `__telefunc_shieldGen_${genRandomId()}.ts`)
  const aggSource = project.createSourceFile(aggFilePath, undefined, { overwrite: true })
  try {
    return generateShieldsFromAggregate(project, files, aggFilePath, aggSource)
  } finally {
    aggSource.delete()
  }
}

function generateShieldsFromAggregate(
  project: Project & { tsConfigFilePath: null | string },
  files: ShieldFileInput[],
  aggFilePath: string,
  aggSource: SourceFile,
): Map<string, ShieldResult> {
  aggSource.addImportDeclaration({
    moduleSpecifier: getImportPath(aggFilePath, getTypeToShieldPath()),
    namedImports: ['TypeToShield', 'ShieldStr', 'ShieldField'],
  })

  type Plan = { filePath: string; exportList: ExportList; fileTag: string }
  const plans: Plan[] = []

  for (const { filePath, exportList } of files) {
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
    plans.push({ filePath, exportList, fileTag })
  }

  // One walk for the whole batch. After this, no AST mutations happen
  // until the discover loop below finishes — so all the type reads share
  // the same TypeChecker.
  project.resolveSourceFileDependencies()
  assert(project.compilerOptions.get().strict === true)

  const shieldsEscapedName = getShieldsEscapedName(project)

  // Discover. Every kind (main / return / args) is walked independently — a failure on one has
  // no bearing on the others. Each ends up as its own record downstream.
  type Site = { segments: string[]; name: string; expr: string }
  type Discovered = {
    e: ExportList[number]
    fn: string
    mainShield: string | undefined
    returnSites: Site[]
    argumentSites: Site[]
  }
  const discoveredByFilePath = new Map<string, Discovered[]>()
  for (const { filePath, exportList, fileTag } of plans) {
    const discovered: Discovered[] = []
    for (const e of exportList) {
      const fn = `${e.exportName}__${fileTag}`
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
      // The emitted shields always use array form (wrapped in `[...]`) so the runtime
      // `verifyOuter` only has to handle one shape.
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
    discoveredByFilePath.set(filePath, discovered)
  }

  // Combined-literal alias per side. Each side resolves independently of the others (and of the
  // main shield) — no implicit failure chain.
  for (const discovered of discoveredByFilePath.values()) {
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

  const result = new Map<string, ShieldResult>()

  for (const { filePath } of files) {
    const records: GeneratedShield[] = []
    let shieldCode = [
      'import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";',
      'const __telefunc_t = __telefunc_shield.type;',
    ].join('\n')

    for (const d of discoveredByFilePath.get(filePath) ?? []) {
      const fnRef = d.e.localName || d.e.exportName
      const common = { project, telefuncFilePath: filePath, telefunctionName: d.e.exportName }
      const ret = processSide(d, d.returnSites, 'SubRet', '__applyReturnShields', fnRef)
      const args = processSide(d, d.argumentSites, 'SubArgs', '__applyArgumentShields', fnRef)

      if (d.mainShield !== undefined) shieldCode += `\n__applyShield(${fnRef}, ${d.mainShield});`
      if (ret) shieldCode += ret.code
      if (args) shieldCode += args.code

      records.push({ ...common, kind: ShieldKind.Main, failed: d.mainShield === undefined })
      if (ret) records.push({ ...common, kind: ShieldKind.Return, failed: ret.failed })
      if (args) records.push({ ...common, kind: ShieldKind.Args, failed: args.failed })
    }
    shieldCode += '\n'
    result.set(filePath, { shield: shieldCode, records })
  }

  return result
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

// Per-tsconfig batch policy: discover every `.telefunc.ts` already loaded
// into the project (tsconfig's `include` is the authority), pre-validate
// each one (exportList computed here so parse errors fall through to the
// per-file path with the original error), then call the primitive once.
async function runBatchForTsConfig(
  project: Project & { tsConfigFilePath: null | string },
  extensionImports: string[],
): Promise<void> {
  const debug = process.env.TELEFUNC_SHIELD_DEBUG
  const _t0 = Date.now()
  const { tsConfigFilePath } = project

  const telefuncSources = project.getSourceFiles().filter((sf) => sf.getFilePath().endsWith('.telefunc.ts'))
  if (telefuncSources.length === 0) return

  // The transform prepends the extension imports, so the batch must analyze
  // that same text for its results to match the incoming code.
  const inputs: ShieldFileInput[] = []
  for (const sf of telefuncSources) {
    const filePath = sf.getFilePath()
    const code = [...extensionImports, sf.getFullText()].join('\n')
    let exportList: ExportList
    try {
      exportList = await getExportList(code, filePath)
    } catch {
      // Skip — per-file path will re-raise the original error for the user.
      continue
    }
    inputs.push({ filePath, code, exportList })
  }
  if (inputs.length === 0) return

  if (debug) {
    process.stderr.write(`[telefunc] batch start: tsconfig=${tsConfigFilePath} telefuncFiles=${inputs.length}\n`)
  }

  // Writes happen before the first type read, so they still cost one Program.
  for (const { filePath, code } of inputs) {
    setTelefuncFileText(project, project.getSourceFileOrThrow(filePath), code)
  }

  const shields = generateShieldsForFiles(project, inputs)
  for (const { filePath, code } of inputs) {
    const result = shields.get(filePath)
    if (result !== undefined) cacheShield(filePath, code, project, result)
  }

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
  const project = ensureProjectHasFile(telefuncFilePath, telefuncFileCode, '/fake-user-root-dir/', true)
  const exportList = await getExportList(telefuncFileCode, telefuncFilePath)
  const shields = generateShieldsForFiles(project, [{ filePath: telefuncFilePath, code: telefuncFileCode, exportList }])
  const result = shields.get(telefuncFilePath)
  assert(result !== undefined)
  return result.shield
}

// Exercises the multi-file primitive directly. Each input is loaded
// into the (shared) no-tsconfig project under a unique virtual path so
// repeated calls don't collide.
async function testGenerateShieldsForFiles(files: { fileName: string; code: string }[]): Promise<Map<string, string>> {
  const dir = `/test-${genRandomId()}`
  let project: (Project & { tsConfigFilePath: null | string }) | undefined
  const inputs: ShieldFileInput[] = []
  for (const { fileName, code } of files) {
    const filePath = path.posix.join(dir, fileName)
    project = ensureProjectHasFile(filePath, code, '/fake-user-root-dir/', true)
    inputs.push({ filePath, code, exportList: await getExportList(code, filePath) })
  }
  assert(project)
  const shields = generateShieldsForFiles(project, inputs)
  return new Map(inputs.map(({ filePath }, i) => [files[i]!.fileName, shields.get(filePath)!.shield]))
}

function getImportPath(importer: string, importedFile: string, p: typeof path = path) {
  assert(importedFile.endsWith('.ts'))
  const relative = p.relative(p.dirname(importer), importedFile)

  // A file on another Windows drive has no relative path, so import it by absolute path
  const importPath = p.isAbsolute(relative) ? relative : `./${relative}`
  return importPath
    .slice(0, -1 * '.ts'.length)
    .split(p.sep)
    .join('/')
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
