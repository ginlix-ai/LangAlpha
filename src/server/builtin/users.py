"""Users: their account and settings, the terms they accept, their reports,
and the notices and pushes that reach them."""

from __future__ import annotations

from src.packs import HttpPart, Pack, ServerPart


def _http() -> HttpPart:
    from src.server.app.features import router as features_router
    from src.server.app.push_devices import router as push_devices_router
    from src.server.app.reports import router as reports_router
    from src.server.app.users import router as users_router
    from src.server.app.vendor_terms import router as vendor_terms_router

    return HttpPart(
        routers=(
            users_router,  # /api/v1/users/* - User management
            vendor_terms_router,  # /api/v1/vendor-terms - Terms the user accepts
            reports_router,  # /api/v1/reports - Reports forwarded to the platform
            push_devices_router,  # /api/v1/users/me/push-devices - Phones for push notifications
            features_router,  # /api/v1/features/* - Feature flags (per-user resolved)
        ),
    )


def _notices() -> None:
    from src.server.services import notices

    notices.register_outbox_executors()


def _pushes() -> None:
    # Registered with push off too: its rows then ack as no-ops.
    from src.server.services.push import notify

    notify.register_outbox_executors()


PACK = Pack(
    name="server.users",
    server=ServerPart(http=_http, outbox_executors=(_notices, _pushes)),
)
