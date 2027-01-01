"""What each ownership form is, so the statistics ask a spec instead of testing form names."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class OwnershipForm:
    form: str
    in_statistics: bool


FORMS = {
    f.form: f for f in (
        OwnershipForm("3", False),
        OwnershipForm("3/A", False),
        OwnershipForm("4", True),
        OwnershipForm("4/A", True),
        OwnershipForm("5", False),
        OwnershipForm("5/A", False),
    )
}


def form_spec(form: object) -> OwnershipForm | None:
    return FORMS.get(form.strip().upper()) if isinstance(form, str) else None
