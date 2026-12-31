"""Request and response shapes of the knowledge base API
(``/api/v1/knowledge``). A knowledge base's files are read through the
Drive's routes with the space's ``id`` or ``folder``."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from src.server.database.drive.publications import NOTE_MAX, SUMMARY_MAX, TITLE_MAX


class DriveSourceOut(BaseModel):
    """A Drive file, folder or memo an entry was published from."""

    kind: Literal["drive"] = "drive"
    space_id: str
    #: Its id in that space, which a move or rename keeps.
    entry_id: str | None = None
    #: Its path there when it was published.
    path: str | None = None


class ThreadSourceOut(BaseModel):
    """A thread an entry was published from."""

    kind: Literal["thread"] = "thread"
    thread_id: str


#: Where an entry was published from; shown only to who published it.
SourceOut = Annotated[DriveSourceOut | ThreadSourceOut, Field(discriminator="kind")]


class KnowledgeEntryOut(BaseModel):
    root_entry_id: str
    #: The entry's file or folder in the knowledge base.
    path: str
    kind: Literal["file", "folder"]
    #: Its top is a memo, published as one.
    memo: bool = False
    title: str
    summary: str
    #: Who published it first.
    publisher_id: str
    publisher_name: str | None = None
    yours: bool
    #: Whether the caller may publish an update of it or unpublish it.
    may_change: bool
    #: Its number of publishes; its latest's ``seq``.
    seq: int
    published_at: datetime
    first_published_at: datetime
    source: SourceOut | None = None
    #: For the latest publish's publisher: whether the source holds anything
    #: the entry does not, or the other way. Null where it cannot be told.
    source_changed: bool | None = None


class KnowledgeEntriesOut(BaseModel):
    entries: list[KnowledgeEntryOut]
    next_cursor: str | None


class PublishedFileOut(BaseModel):
    entry_id: str
    #: Its path in the knowledge base now; null once purged.
    path: str | None
    #: The version this publish left it at.
    seq: int
    #: Whether it is still in the entry.
    live: bool


class PublicationOut(BaseModel):
    publication_id: str
    seq: int
    title: str
    summary: str
    note: str | None
    publisher_id: str
    publisher_name: str | None = None
    yours: bool
    published_at: datetime
    source: SourceOut | None = None
    files: list[PublishedFileOut]


class KnowledgeHistoryOut(BaseModel):
    publications: list[PublicationOut]


class DriveSourceIn(BaseModel):
    kind: Literal["drive"]
    #: The Drive space the source is in, as ``/api/v1/drive/{space}`` names
    #: it: its id or folder.
    space: str = Field(min_length=1, max_length=300)
    #: The file, folder or memo's path in it.
    path: str = Field(min_length=1, max_length=4096)
    #: The entry the caller picked: published from where it is now, and
    #: refused (``not_found``) once it is gone, whatever took its path.
    entry_id: UUID | None = None


class ThreadSourceIn(BaseModel):
    kind: Literal["thread"]
    thread_id: UUID


SourceIn = Annotated[DriveSourceIn | ThreadSourceIn, Field(discriminator="kind")]


class PublishIn(BaseModel):
    #: What to publish. Left out with ``entry``, the update reads the source
    #: the entry was last published from.
    source: SourceIn | None = None
    #: A new entry's name, one path segment at the top of the knowledge base
    #: (a ``/`` in it is refused ``invalid``); the source's name by default.
    #: A thread's page is named by its title.
    path: str | None = Field(default=None, min_length=1, max_length=4096)
    #: The source's name by default, or the entry's last title on an update.
    title: str | None = Field(default=None, min_length=1, max_length=TITLE_MAX)
    summary: str | None = Field(default=None, max_length=SUMMARY_MAX)
    #: What changed, for an update.
    note: str | None = Field(default=None, max_length=NOTE_MAX)
    #: An entry of the knowledge base to update, by its id or its path there.
    entry: str | None = Field(default=None, min_length=1, max_length=4096)

    @model_validator(mode="after")
    def _shape(self) -> PublishIn:
        if self.source is None and self.entry is None:
            raise ValueError("send a source, or the entry to update from its own")
        if self.entry is not None and self.path is not None:
            raise ValueError("an update keeps the entry where it is: send path or entry")
        if isinstance(self.source, ThreadSourceIn) and self.path is not None:
            raise ValueError("a thread's page is named by its title: send title, not path")
        return self


class PublishOut(BaseModel):
    entry: KnowledgeEntryOut
    #: True for a new entry, false for an update.
    created: bool


class UnpublishedOut(BaseModel):
    #: The trash item the entry went to.
    trash_id: str


class PublishedInOut(BaseModel):
    """What a source was published as in one knowledge base."""

    space_id: str
    #: ``kb-org`` or ``kb-team-<slug>``.
    folder: str
    #: The team's or organization's name.
    name: str | None
    entries: list[KnowledgeEntryOut]


class PublishedAsOut(BaseModel):
    #: Each knowledge base the caller reaches where the source's last publish
    #: is a live entry; one with none is left out.
    knowledge_bases: list[PublishedInOut]
