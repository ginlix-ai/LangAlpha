"""The organization catalog: skills an organization publishes to its members.

An item is one skill, by name; each publish writes a version that never
changes; the item has at most one live version and one draft. Maintainers
publish and choose what is live; deployers (org admins, and team admins for
their teams) choose who it reaches. Every change holds the item through
``edit``; a refusal is a ``CatalogRefusal`` (``errors``). The routes are
``app/org_catalog.py``; the agent gets what reaches a member through
``delivery``.
"""
