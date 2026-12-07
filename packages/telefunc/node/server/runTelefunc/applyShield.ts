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
  const { telefunction, telefunctionArgs, telefunctionName, telefuncFilePath } = runContext
  const refusal = getRefusal(runContext)
  if (!refusal) {
    if (isProduction() && shieldIsMissing(telefunction)) {
      assertWarning(
        telefunctionArgs.length === 0,
        `The telefunction ${telefunctionName}() (${telefuncFilePath}) accepts arguments yet is missing shield(), see https://telefunc.com/shield`,
        { onlyOnce: true },
      )
    }
    return { isValidRequest: true }
  }

  logShieldError(
    {
      telefunctionName,
      telefuncFilePath,
      subject: 'the arguments passed',
      ...refusal,
    },
    runContext.serverConfig.log.shieldErrors,
  )

  return { isValidRequest: false }
}

/** Why the arguments are refused, if they are. */
function getRefusal(runContext: ApplyShieldContext): { wrongType: string; extra?: string } | null {
  const { telefunction, telefunctionArgs, telefuncFilePath } = runContext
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
