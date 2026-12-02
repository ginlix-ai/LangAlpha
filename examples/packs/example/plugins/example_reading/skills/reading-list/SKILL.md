---
name: reading-list
description: "Keeping the user's reading list: when to add a page with AddReadingItem, and where to read the list back. Read it when the user asks to save a page for later or asks what is on their list."
---

# The reading list

The user's reading list is a list of web pages they mean to read later, which
they see and prune in the app.

- **Adding**: call `AddReadingItem` with the page's full address and a short
  title the user will recognise. Add a page only when the user asks to keep it,
  not every page you cite.
- **Reading it back**: the list is `.agents/user/profile/reading_list.json`,
  newest first. It is read-only; the tool is the one way to add, and the user
  removes items in the app.
