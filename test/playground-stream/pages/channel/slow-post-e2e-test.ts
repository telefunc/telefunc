export { testSlowPost, SLOW_POST_THROTTLE }

import { page, test, expect, autoRetry } from '@brillout/test-e2e'
import { getResult, defined } from '../../e2e-utils'
import { onSlowLink } from '../../slowLinkCard'
import type { ChannelState } from './Channel'

/** The `config.channel.sseFlushThrottle` of the lane that runs this suite: the page confirms once a second. */
const SLOW_POST_THROTTLE = 1000

function testSlowPost() {
  // 60/s of 4 KiB for 5 s, on a link that keeps up. A stop of the page or the server delays a confirmation past what
  // the server allows a page that keeps up, and that run may lose messages, so it may be void (`onSlowLink`).
  test('channel: a lossy broadcast on SSE whose POSTs go once a second delivers every message on a link that keeps up', async () => {
    await onSlowLink(
      {
        slackMs: 100,
        // It checks that every message arrived.
        aStopCouldPassIt: false,
      },
      async () => {
        await page.click('#channel-test-lossy-ticker')
        return autoRetry(
          async () => defined((await getResult<ChannelState>('#channel-state')).lossyTicker, 'the lossy-ticker row'),
          { timeout: 40_000 },
        )
      },
      (ticker) => expect(ticker).deep.equal({ ...ticker, received: 300, last: 299 }),
    )
  })
}
