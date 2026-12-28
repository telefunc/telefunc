export { generateShield }
export { logResult }
export { logShieldFailures }

// For ./generateShield.spec.ts
export { testGenerateShield }

import { Project, SourceFile, getCompilerOptionsFromTsConfig, ts } from 'ts-morph'
import { assert, assertUsage, assertWarning } from '../../../../utils/assert.js'
import { assertModuleScope } from '../../../../utils/assertModuleScope.js'
import { genRandomId } from '../../../../utils/genRandomId.js'
import { unique } from '../../../../utils/unique.js'
import { type ExportList, getExportList } from '../getExportList.js'
import { findTsConfig } from './findTsConfig.js'
import { getMember } from './getMember.js'
import { getTsConfigFiles, getTypeFiles } from './getShieldFiles.js'
import { ShieldWriter, type ShieldTypes } from './ShieldWriter.js'
import { writeArgumentShields, writeReturnShields } from './writeNestedShields.js'
import fs from 'node:fs'
import path from 'node:path'
import pc from '@brillout/picocolors'
import { fileURLToPath } from 'node:url'
const __dirname_ = path.dirname(fileURLToPath(import.meta.url))

type GeneratedShield = {
  telefuncFilePath: string
  telefunctionName: string
  project: Project
  /** A telefunction of type `any` has no shield */
  isMissing: boolean
  /** The types of its file are too large to check all of them */
  isIncomplete: boolean
}

assertModuleScope('generateShield/generateShield.ts')
/** The shields that aren't logged yet */
const generatedShields: GeneratedShield[] = []
const knownShields = new Map<string, GeneratedShield>()
const projects: Record<string, Project> = {}

function generateShield(
  telefuncFileCode: string,
  telefuncFilePath: string,
  appRootDir: string,
  exportList: ExportList,
  addDependencies?: (files: string[]) => void,
): string {
  const tsConfigFilePath = findTsConfig(telefuncFilePath, appRootDir)
  // Before getProject(), which fails on a wrong config
  if (tsConfigFilePath) addDependencies?.(getTsConfigFiles(tsConfigFilePath))
  const project = getProject(telefuncFilePath, telefuncFileCode, appRootDir, tsConfigFilePath)
  const shieldCode = generateShieldCode(project, telefuncFilePath, exportList)
  addDependencies?.(getTypeFiles(project.getSourceFileOrThrow(telefuncFilePath), project))
  return shieldCode
}

function getProject(
  telefuncFilePath: string,
  telefuncFileCode: string,
  appRootDir: string,
  tsConfigFilePath: string | null,
): Project {
  const key = tsConfigFilePath ?? '__no_tsconfig'
  const compilerOptions = {
    // When shield() generation fails, avoid showing unrelated errors in TypeScript diagnostics
    skipLibCheck: true,
    noUnusedLocals: false,
    // Without it, TypeScript reads `string | null` as `string`
    strict: true,
    strictNullChecks: true,
  }

  if (!projects[key]) {
    let project: Project
    if (!tsConfigFilePath) {
      project = projects[key] = new Project({
        compilerOptions,
      })
    } else {
      project = projects[key] = new Project({
        tsConfigFilePath,
        // Add all project files, which is needed for picking up the Telefunc.Context value
        //  - What `Telefunc.Context` is, is explained at https://telefunc.com/getContext#typescript
        skipAddingFilesFromTsConfig: false,
        compilerOptions,
      })

      const compilerOptionsUser = getCompilerOptionsFromTsConfig(tsConfigFilePath)
      // Since TypeScript 6, a missing `strict` means `true`
      assertUsage(
        compilerOptionsUser.options.strict !== false,
        `Set \`compilerOptions.strict\` to \`true\` in ${tsConfigFilePath} (needed for shield() generation)`,
      )
    }

    const compilerOptionsResolved = project.compilerOptions.get()
    assert(compilerOptionsResolved.strict === true)
    assert(compilerOptionsResolved.skipLibCheck === true)

    project.addSourceFileAtPath(getShieldTypesPath())
  }
  const project = projects[key]!

  if (!tsConfigFilePath) {
    project.createSourceFile(
      telefuncFilePath,
      telefuncFileCode,
      // We need `overwrite` because `telefuncFilePath` already exists on the filesystem
      { overwrite: true },
    )
  }

  // A file created since the project was loaded, in dev or while a build watches
  if (tsConfigFilePath && !project.getSourceFile(telefuncFilePath)) project.addSourceFilesFromTsConfig(tsConfigFilePath)

  const telefuncFileSource = project.getSourceFile(telefuncFilePath)
  assertTelefuncFilesSource(telefuncFileSource, { project, telefuncFilePath, tsConfigFilePath, appRootDir })
  // The code written in the file at `telefuncFilePath` isn't equal `telefuncFileCode` because of transforms
  telefuncFileSource.replaceWithText(telefuncFileCode)

  project.resolveSourceFileDependencies()
  return project
}

function generateShieldCode(project: Project, telefuncFilePath: string, exportList: ExportList): string {
  const telefuncFile = project.getSourceFileOrThrow(telefuncFilePath)
  const getAliasName = (index: number) => `__telefunc_type${index}`
  telefuncFile.addStatements(
    exportList.map(({ localName }, i) => `type ${getAliasName(i)} = __telefunc_Type<typeof ${localName}>;`),
  )
  const checker = project.getTypeChecker().compilerObject
  const writer = new ShieldWriter(checker, getShieldTypes(project, checker))
  const statements: string[] = []
  const generated: string[] = []
  // All exports of `.telefunc.js` files must be functions, thus we generate a shield() for each export.
  // If an export isn't a function then the error message is a bit ugly: https://github.com/telefunc/telefunc/issues/142
  for (const [i, { exportName, localName }] of exportList.entries()) {
    const telefunction = telefuncFile.getTypeAliasOrThrow(getAliasName(i)).getType().compilerType
    const type = getMember(telefunction, 'type', checker)
    if (type.flags & ts.TypeFlags.Any) {
      const telefunctionName = exportName
      addGeneratedShield({ telefuncFilePath, telefunctionName, project, isMissing: true, isIncomplete: false })
      continue
    }
    if (checker.getSignaturesOfType(type, ts.SignatureKind.Call).length === 0) continue
    assert(localName !== null)
    statements.push(`__applyShield(${localName}, ${writer.writeParameters(telefunction)});`)
    const returnShields = writeReturnShields(telefunction, writer)
    if (returnShields) statements.push(`__applyReturnShields(${localName}, { ${returnShields} });`)
    const argumentShields = writeArgumentShields(telefunction, writer)
    if (argumentShields) statements.push(`__applyArgumentShields(${localName}, { ${argumentShields} });`)
    generated.push(exportName)
  }
  if (statements.length === 0) return ''
  const code = [
    'import { __applyShield, shield as __telefunc_shield, __applyReturnShields, __applyArgumentShields } from "telefunc";',
    'const __telefunc_t = __telefunc_shield.type;',
    ...writer.writeVariables(),
    ...statements,
  ]
  const { isIncomplete } = writer
  for (const telefunctionName of generated) {
    addGeneratedShield({ telefuncFilePath, telefunctionName, project, isMissing: false, isIncomplete })
  }
  return `${code.join('\n')}\n`
}

/** Each telefunction is logged once per result: a build with several server environments generates its shield for each of
 *  them, and a watching build generates it again. */
function addGeneratedShield(shield: GeneratedShield): void {
  const id = `${shield.telefuncFilePath} ${shield.telefunctionName}`
  const known = knownShields.get(id)
  if (known?.isMissing === shield.isMissing && known.isIncomplete === shield.isIncomplete) return
  knownShields.set(id, shield)
  generatedShields.push(shield)
}

/** What `./shieldTypes.ts` declares, in the user's project. */
function getShieldTypes(project: Project, checker: ts.TypeChecker): ShieldTypes {
  const file = project.getSourceFileOrThrow(getShieldTypesPath())
  const getProperties = (typeName: string) =>
    checker.getPropertiesOfType(file.getTypeAliasOrThrow(typeName).getType().compilerType)
  const named = getProperties('NamedTypes')
    .map((property) => ({ name: property.name, type: checker.getTypeOfSymbol(property) }))
    // A type that the user's project doesn't know is `any`, for example `File` without the DOM types
    .filter(({ type }) => !(type.flags & ts.TypeFlags.Any))
  const [marker] = getProperties('ShieldsMarker')
  assert(marker)
  return { named, markerName: marker.escapedName }
}

async function testGenerateShield(telefuncFileCode: string): Promise<string> {
  const telefuncFilePath = path.join(__dirname_, `virtual-${genRandomId()}.telefunc.ts`)
  const project = getProject(telefuncFilePath, telefuncFileCode, '/fake-user-root-dir/', null)
  const exportList = getExportList(telefuncFileCode, telefuncFilePath)
  return generateShieldCode(project, telefuncFilePath, exportList)
}

function logResult(appRootDir: string, logSuccessPrefix: string, logIntro: null | string) {
  // `generatedShields` is empty for JavaScript users
  if (generatedShields.length === 0) return
  if (logIntro) console.log(logIntro)
  const generated = generatedShields.filter((shield) => !shield.isMissing)
  if (generated.length > 0) {
    let noun = 'telefunction'
    if (generated.length > 1) noun += 's'
    console.log(
      `${logSuccessPrefix} shield() generated for the ${noun} ${formatGeneratedShields(generated, appRootDir)}`,
    )
  }
  logShieldFailures(appRootDir)
}

/** Turbopack calls it for each file: it runs loaders in several processes, and has no hook for the build's end. */
function logShieldFailures(appRootDir: string) {
  const missing = generatedShields.filter((shield) => shield.isMissing)
  if (missing.length > 0) warnMissing(missing, appRootDir)
  const incomplete = generatedShields.filter((shield) => shield.isIncomplete)
  const incompleteFiles = unique(incomplete.map(({ telefuncFilePath }) => path.relative(appRootDir, telefuncFilePath)))
  assertWarning(
    incomplete.length === 0,
    `The types used in ${formatList(incompleteFiles)} are too large to check all of them: the generated shield() accepts any value for the rest. See https://telefunc.com/shield#typescript-automatic for more information.`,
    { onlyOnce: false },
  )
  generatedShields.length = 0
}

function warnMissing(missing: GeneratedShield[], appRootDir: string): void {
  let reason = `its type is ${pc.cyan('any')}: give it a function type`
  // An import that TypeScript can't resolve is `any` too
  const errors = unique(missing.map(({ project }) => project))
    .map(getTypeScriptErrors)
    .join('')
  if (errors) {
    console.log(errors)
    reason += ', or fix the TypeScript errors printed above'
  }
  assertWarning(
    false,
    `Failed to generate shield() for ${formatGeneratedShields(missing, appRootDir)}, because ${reason}. See https://telefunc.com/shield#typescript-automatic for more information.`,
    { onlyOnce: false },
  )
}

function getTypeScriptErrors(project: Project): string {
  return project.formatDiagnosticsWithColorAndContext(project.getPreEmitDiagnostics())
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

function getShieldTypesPath(): string {
  try {
    return fs.realpathSync(`${__dirname_}/shieldTypes.d.ts`)
  } catch {
    return fs.realpathSync(`${__dirname_}/shieldTypes.ts`)
  }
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

  const shieldTypesFile = project.getSourceFileOrThrow(getShieldTypesPath())
  const sourceFiles = project
    .getSourceFiles()
    .filter((sourceFile) => sourceFile !== shieldTypesFile)
    .map((sourceFile) => sourceFile.getFilePath())
  if (tsConfigFilePath) {
    const msg1 = `The TypeScript configuration ${tsConfigFilePath} doesn't seem to include`
    const msg2 = `Make sure to configure the ${pc.cyan('include')} and ${pc.cyan('exclude')} (or ${pc.cyan(
      'files',
    )}) options of that tsconfig.json` as const
    if (sourceFiles.length === 0) {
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
          `It currently matches the following files:\n${sourceFiles.map((f) => `  ${f}`).join('\n')}`,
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
