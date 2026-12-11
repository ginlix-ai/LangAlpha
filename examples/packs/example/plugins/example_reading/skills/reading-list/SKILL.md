---
name: reading-list
description: "Keeping the user's reading list: when to add a page with AddReadingItem, where to read the list back, and how a script hands back pages it found. Read it when the user asks to save a page for later, asks what is on their list, or wants a script to collect pages for it."
---

# The reading list

The user's reading list is a list of web pages they mean to read later, which
they see and prune in the app.

- **Adding**: call `AddReadingItem` with the page's full address and a short
  title the user will recognise. Add a page only when the user asks to keep it,
  not every page you cite.
- **Once per page**: an address can be spelled several ways
  (`HTTP://Example.com/docs/./intro` and `http://example.com/docs/intro` are
  one page). On a cloud computer, Python has
  `rfc3986`: compare
  `rfc3986.iri_reference(address).encode().normalize().unsplit()` (which
  keeps a non-ASCII host, in its ASCII form) with the list's addresses
  normalized the same way, and skip a page already there. A
  computer that has just started may still be installing it: if
  `import rfc3986` fails, try once more a minute later; if it still fails,
  add the page and tell the user it was not checked against the list.
- **Reading it back**: the list is `.agents/user/profile/reading_list.json`,
  newest first. It is read-only; the tool is the one way to add, and the user
  removes items in the app.
- **Pages a script finds**: code run with ExecuteCode or Bash that turns up
  pages worth keeping publishes each one, and they come back listed after the
  run's result (or with its report, for a run that went to the background):

  ```python
  from job_outbox import publish
  publish("example_page", {"url": "https://example.com/post", "title": "A post"})
  ```

  Publishing adds nothing. Offer the pages, and add the ones the user keeps
  with `AddReadingItem`.
