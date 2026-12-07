export { applyShield }

import { shieldApply, shieldIsMissing, logShieldError } from '../shield.js'
import { assertWarning } from '../../../utils/assert.js'
import { isProduction } from '../../../utils/isProduction.js'
import type { Telefunction } from '../types.js'
import type { ConfigResolved } from '../serverConfig.js'

type ApplyShieldContext = {
  telefunction: Telefunction
  telefunctionName: string
  telefuncFilePath?: string
  telefunctionArgs: unknown[]
  serverConfig: Pick<ConfigResolved, 'log'>
}

function applyShield(runContext: ApplyShieldContext): { isValidRequest: boolean } {
  const refusal = getRefusal(runContext)
  if (!refusal) {
    return { isValidRequest: true }
  }

  logShieldError(
    {
      telefunctionName: runContext.telefunctionName,
      telefuncFilePath: runContext.telefuncFilePath,
      subject: 'the arguments passed',
      ...refusal,
    },
    runContext.serverConfig.log.shieldErrors,
  )

  return { isValidRequest: false }
}

/** Why the arguments are refused, if they are. */
function getRefusal(runContext: ApplyShieldContext): { wrongType: string; extra?: string } | null {
  const { telefunction, telefunctionArgs, telefunctionName, telefuncFilePath } = runContext
  if (!shieldIsMissing(telefunction)) {
    const applyResult = shieldApply(telefunction, telefunctionArgs)
    if (applyResult === true) return null
    return { wrongType: applyResult, extra: `Arguments: \`${formatShieldArgs(telefunctionArgs)}\`.` }
  }
  // No build generates a shield for the `telefunctions` passed to `serve()`: without shield(), they accept no argument.
  if (telefuncFilePath === undefined && telefunctionArgs.length > 0) {
    return {
      wrongType: `${telefunctionArgs.length} arguments to a telefunction without shield(), see https://telefunc.com/shield`,
    }
  }
  if (isProduction()) {
    assertWarning(
      telefunctionArgs.length === 0,
      `The telefunction ${telefunctionName}() (${telefuncFilePath}) accepts arguments yet is missing shield(), see https://telefunc.com/shield`,
      { onlyOnce: true },
    )
  }
  return null
}

function formatShieldArgs(args: unknown[]): string {
  try {
    return JSON.stringify(args, (_key, value: unknown) => (typeof value === 'bigint' ? `${value}n` : value))
  } catch {
    // A revived argument may be circular.
    return '[unserializable arguments]'
  }
}
