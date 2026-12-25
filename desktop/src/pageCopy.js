'use strict'

// Loaded by the shell's two local pages ahead of their own script. Neither can
// fetch anything, so main opens them with their words in the query
// (`pageQuery` in language.js) and this puts them on the page.

const query = new URLSearchParams(location.search)
const COPY = JSON.parse(query.get('copy'))

document.documentElement.lang = query.get('lang')

/** The page's words for `key`, `{{name}}` filled from `values`. */
function words(key, values = {}) {
  return COPY[key].replace(/\{\{(\w+)\}\}/g, (_match, name) => String(values[name]))
}

/** `text` on `element`, with what sits between backticks as code. */
function withCode(element, text) {
  element.replaceChildren(...text.split('`').map((part, i) => {
    if (i % 2 === 0) return part
    const code = document.createElement('code')
    code.textContent = part
    return code
  }))
}

for (const element of document.querySelectorAll('[data-copy]')) withCode(element, words(element.dataset.copy))
