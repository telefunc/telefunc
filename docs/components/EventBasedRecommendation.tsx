export { EventBasedRecommendation }

import React from 'react'
import { Link } from '@brillout/docpress'

function EventBasedRecommendation() {
  return (
    <blockquote>
      <p>
        Before you opt out, read <Link href="/best-practices" />: it shows how one function for each event keeps your
        permissions simple.
      </p>
      <p>
        <a href="https://github.com/telefunc/telefunc/issues/new">Feel free to reach out</a> if you have questions.
      </p>
    </blockquote>
  )
}
