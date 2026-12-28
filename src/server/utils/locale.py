"""The language to write in for a person, as a BCP 47 tag."""

import re

#: The shape of a tag. ``users.locale`` and a request header hold whatever a
#: client sent, and the tag is written into prompts.
_TAG = re.compile(r"[A-Za-z]{2,3}(-[A-Za-z0-9]{2,8}){0,3}")


def is_locale_tag(value: str | None) -> bool:
    return bool(value and _TAG.fullmatch(value))


def first_accept_language(header: str | None) -> str:
    """First language tag of an Accept-Language header, quality params stripped."""
    if not header:
        return ""
    return header.split(",")[0].split(";")[0].strip()


def reader_locale(saved: str | None, accept_language: str | None) -> str | None:
    """The language a person reads the app in: the one on their account, else
    the request's first Accept-Language. None when neither is a language.

    ``users.locale`` is null until someone picks a language, so null means
    "unknown", not English. The web app sends the language it is showing as
    Accept-Language where the server needs it, since a cookie can set that
    apart from the browser's.
    """
    for value in (saved, first_accept_language(accept_language)):
        # The account keeps whatever spelling a client sent, zh_CN included.
        tag = (value or "").replace("_", "-")
        if is_locale_tag(tag):
            return tag
    return None
