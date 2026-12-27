export { getTsConfigFiles, getTypeFiles }

import { ts, type Project, type SourceFile } from 'ts-morph'
import path from 'node:path'

/** The TypeScript config and the ones it extends. */
function getTsConfigFiles(tsConfigFilePath: string): string[] {
  const tsConfig = ts.readJsonConfigFile(tsConfigFilePath, ts.sys.readFile)
  const host = { ...ts.sys, readDirectory: () => [] }
  ts.parseJsonSourceFileConfigFileContent(tsConfig, host, path.dirname(tsConfigFilePath))
  return [tsConfigFilePath, ...(tsConfig.extendedSourceFiles ?? [])]
}

/** The files that decide the types of a file: what it imports, and what declares types for the whole app. */
function getTypeFiles(file: SourceFile, project: Project): string[] {
  const files = new Set([file, ...project.getSourceFiles().filter(declaresGlobalTypes)])
  // The loop also reaches the files it adds
  for (const typeFile of files) {
    typeFile.getReferencedSourceFiles().forEach((imported) => files.add(imported))
  }
  return [...files].map((typeFile) => typeFile.getFilePath())
}

/** For example a `TelefuncContext.d.ts`. */
function declaresGlobalTypes(file: SourceFile): boolean {
  if (!ts.isExternalModule(file.compilerNode)) return true
  return file.getModules().some((module) => module.hasDeclareKeyword())
}
