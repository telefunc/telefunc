import assert from 'node:assert'
import path from 'node:path'
import { execSync } from 'node:child_process'
import { createRequire } from 'node:module'
import type { TolerateError } from '@brillout/test-e2e'
const require = createRequire(import.meta.url)

const args = process.argv
const root = cmd('git rev-parse --show-toplevel')
const globalConfigFileName = 'test-e2e.config.mjs'
const localConfigFileName = '.test-e2e.json'
const projectFiles = getProjectFiles()
let DEBUG = false

// [ENTRY] CI
if (args.includes('--ci')) logMatrix()
// [ENTRY] Vitest
export { prepare }
// [ENTRY] Local inspection
if (args.includes('--debug')) {
  DEBUG = true
  logMatrix()
}

type MatrixEntry = { jobName: string; TEST_FILES: string; jobCmd: string } & Setup
type Job = {
  jobName: string
  jobTests: { testFilePath: string; localConfig: LocalConfig | null }[] | null
  jobSetups: Setup[]
  jobCmd: string
  groups: Record<string, string[]> | null
}
type Setup = { os: string; node_version: string }
type LocalConfig = { ci: { job: string; inspect: true } }
type GlobalConfig = {
  ci?: { jobs: { name: string; setups: Setup[]; command?: string; groups?: Record<string, string[]> }[] }
  tolerateError?: TolerateError
}

function getProjectFiles(): string[] {
  const projectFiles1 = cmd('git ls-files', { cwd: root }).split(' ')
  // Also include untracked files.
  //  - In other words, we remove git ignored files. (Staged files are tracked and listed by `$ git ls-files`.)
  //  - `git ls-files --others --exclude-standard` from https://stackoverflow.com/questions/3801321/git-list-only-untracked-files-also-custom-commands/3801554#3801554
  const projectFiles2 = cmd('git ls-files --others --exclude-standard', { cwd: root }).split(' ')
  return [...projectFiles1, ...projectFiles2]
}

async function prepare(): Promise<Job[]> {
  const testFiles = projectFiles.filter((file) => file.includes('.test.'))

  const jobs: Job[] = await getJobs(testFiles)

  assertTestFilesCoverage(testFiles, jobs)
  jobs.forEach(assertGroups)

  return jobs
}

async function getJobs(testFiles: string[]): Promise<Job[]> {
  const jobs: Job[] = []

  const globalConfigFile = getGlobalConfigFile(projectFiles)
  const localConfigFiles = getLocalConfigFiles(projectFiles)
  if (globalConfigFile && localConfigFiles.length === 0) throw new Error('No file `.test-e2e.json` found')

  if (localConfigFiles.length >= 1) {
    if (!globalConfigFile) throw new Error(`Config file \`${globalConfigFileName}\` not found`)
    const { default: config } = (await import(globalConfigFile)) as { default: GlobalConfig }
    const { ci } = config
    assert(ci)
    ci.jobs.forEach((jobSpec) => {
      assert(typeof jobSpec.name === 'string')
      jobSpec.setups.forEach((setup) => {
        assert(typeof setup.os === 'string')
        assert(typeof setup.node_version === 'string')
      })

      jobs.push({
        jobName: jobSpec.name,
        jobSetups: jobSpec.setups,
        jobCmd: jobSpec.command ?? 'pnpm exec test-e2e',
        jobTests: jobSpec.command ? null : [],
        groups: jobSpec.groups ?? null,
      })
    })
  }

  localConfigFiles.forEach((localConfigFile) => {
    const localConfig: LocalConfig = require(path.join(root, localConfigFile))

    const jobName = localConfig.ci.job
    assert(jobName)
    assert(typeof jobName === 'string')

    const dir =
      path.dirname(localConfigFile) +
      // `$ git ls-files` returns posix paths
      path.posix.sep
    const jobTests = testFiles.filter((f) => f.startsWith(dir)).map((file) => ({ testFilePath: file, localConfig }))
    assert(
      jobTests.length > 0,
      `No test files found in \`${dir}\` (for \`${localConfigFile}\`). Test files: \n${JSON.stringify(testFiles, null, 2)}`,
    )

    const job = jobs.find((job) => job.jobName == jobName)
    if (job === undefined) {
      assert(globalConfigFile)
      throw new Error(`Make sure ${jobName} is defined in ${globalConfigFile}`)
    }
    assert(job.jobTests)
    job.jobTests.push(...jobTests)
  })

  return jobs
}

type GlobalConfigFilePath = `${string}${typeof globalConfigFileName}`
function getGlobalConfigFile(projectFiles: string[]) {
  const matches = projectFiles.filter((file) => file.endsWith(globalConfigFileName)) as GlobalConfigFilePath[]
  if (matches.length > 1) throw new Error(`Only one file \`${globalConfigFileName}\` is allowed`)
  if (matches.length === 0) return null
  const globalConfigFile = path.join(root, matches[0]) as GlobalConfigFilePath
  return globalConfigFile
}

type LocalConfigFilePath = `${string}${typeof localConfigFileName}`
function getLocalConfigFiles(projectFiles: string[]) {
  const localConfigFiles = projectFiles.filter((file) => file.endsWith(localConfigFileName)) as LocalConfigFilePath[]
  return localConfigFiles
}

async function getMatrix(): Promise<MatrixEntry[]> {
  let jobs = await prepare()

  if (jobs.some((job) => job.jobTests?.some((t) => t.localConfig?.ci.inspect))) {
    // Filter
    jobs.forEach((job) => {
      job.jobTests = job.jobTests && job.jobTests.filter((t) => t.localConfig?.ci.inspect)
    })
    jobs = jobs.filter((job) => job.jobTests && job.jobTests.length > 0)

    // Append --inspect
    jobs.forEach((job) => {
      job.jobCmd = `${job.jobCmd} --inspect`
    })
  }

  const matrix: MatrixEntry[] = []
  jobs.forEach(({ jobName, jobTests, jobSetups, jobCmd, groups }) => {
    const testFiles = (jobTests ?? []).map((jobTest) => jobTest.testFilePath)
    // One CI job per group, its files run one after another in the order the group lists them
    const runs: { name: string; files: string[] }[] = groups
      ? Object.entries(groups)
          .map(([group, fileNames]) => ({
            name: `${jobName} (${group})`,
            files: fileNames.flatMap((fileName) => testFiles.filter((file) => path.posix.basename(file) === fileName)),
          }))
          // `--inspect` runs only some of the job's files
          .filter(({ files }) => files.length > 0)
      : [{ name: jobName, files: testFiles }]
    jobSetups.forEach((setup) => {
      runs.forEach(({ name, files }) => {
        matrix.push({ jobCmd, jobName: name + getSetupName(setup), TEST_FILES: files.join(' '), ...setup })
      })
    })
  })

  return matrix
}

function assertTestFilesCoverage(testFiles: string[], jobs: Job[]): void {
  testFiles.forEach((testFile) => {
    const jobsFound = jobs.filter((job) => job.jobTests?.some((jobTest) => jobTest.testFilePath === testFile))
    assert(
      jobsFound.length > 0,
      `Test file ${testFile} isn't included in any job. Jobs: \n${JSON.stringify(jobs, null, 2)}`,
    )
    assert(
      jobsFound.length <= 1,
      `Test ${testFile} is multiple categories: ${jobsFound.map((j) => '`' + j.jobName + '`').join(' ')}.`,
    )
  })
}

// Each test file of the job is in exactly one of its groups, and each file a group lists is one of the job's test files.
function assertGroups({ jobName, jobTests, groups }: Job): void {
  if (!groups) return
  const fileNames = (jobTests ?? []).map((jobTest) => path.posix.basename(jobTest.testFilePath))
  const grouped = Object.values(groups).flat()
  grouped.forEach((fileName) => {
    assert(fileNames.includes(fileName), `\`${jobName}\`'s groups list ${fileName}, which isn't one of its test files.`)
  })
  fileNames.forEach((fileName) => {
    const count = grouped.filter((f) => f === fileName).length
    assert(count === 1, `${fileName} is in ${count} of \`${jobName}\`'s groups, instead of one.`)
  })
}

async function logMatrix(): Promise<void> {
  const matrix = await getMatrix()
  if (DEBUG) {
    console.log(JSON.stringify(matrix, null, 2))
    console.log()
    console.log('Number of jobs: ' + matrix.length)
  } else {
    console.log(`{"include":${JSON.stringify(matrix)}}`)
  }
}

function getSetupName(setup: Setup): string {
  const { os, node_version } = setup
  let osNamePretty = undefined
  if (os === 'ubuntu-latest') {
    osNamePretty = 'Ubuntu'
  }
  if (os === 'macos-latest') {
    osNamePretty = 'Mac'
  }
  if (os === 'windows-latest') {
    osNamePretty = 'Win'
  }
  assert(osNamePretty, `Unknown Operating System ${os}`)
  assert(node_version)
  const setupName = ` - ${osNamePretty} - Node.js ${node_version}`
  return setupName
}

function cmd(command: string, { cwd }: { cwd?: string } = { cwd: undefined }): string {
  let stdout = execSync(command, { encoding: 'utf8', cwd })
  stdout = stdout.split(/\s/).filter(Boolean).join(' ')
  return stdout
}
