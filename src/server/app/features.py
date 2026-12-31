"""User-facing feature flags: discovery and per-user opt-in/out.

The catalog and resolution semantics live in ``src/config/features.py``;
this router only exposes the resolved per-user state and validates writes.
Who holds a ``grant`` feature is another service's to read and change, since
the user can do neither.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.config.product import get_product
from src.packs import load_packs
from src.server.services.features import (
    FeatureNotGrantedError,
    FeatureNotOverridableError,
    FeatureOffFailed,
    FeatureSetByOrganizationError,
    FeatureState,
    UnknownFeatureError,
    UnknownUserError,
    list_feature_grants,
    list_user_features,
    set_feature_grant,
    set_feature_override,
)
from src.server.utils.api import CurrentUserId, ServiceCaller

router = APIRouter(prefix="/api/v1", tags=["features"])


class FeatureListResponse(BaseModel):
    features: list[FeatureState]


class ProductLinksInfo(BaseModel):
    docs: str | None
    download: str | None


class ProductInfo(BaseModel):
    """What the app names the product and links to, from config.yaml's
    ``product`` block, so a build and the server it talks to agree."""

    name: str
    links: ProductLinksInfo
    opening: str | None


class FeaturesResponse(FeatureListResponse):
    # The app's bundle may carry packs this server does not run; it offers
    # only the ones named here, so none of its pages calls a route that is absent.
    packs: list[str]
    product: ProductInfo


class FeatureGrantsResponse(BaseModel):
    user_ids: list[str]


class FeatureOverrideRequest(BaseModel):
    enabled: bool | None = None  # None (or omitted) clears the override


@router.get("/features", response_model=FeaturesResponse)
async def get_features(x_user_id: CurrentUserId):
    """Resolved feature flags for the current user, and the packs this server runs."""
    product = get_product()
    return FeaturesResponse(
        features=await list_user_features(x_user_id),
        packs=[pack.name for pack in load_packs()],
        product=ProductInfo(
            name=product.name,
            links=ProductLinksInfo(**asdict(product.links)),
            opening=product.opening,
        ),
    )


@router.put("/features/{key}", response_model=FeatureListResponse)
async def put_feature_override(
    key: str, request: FeatureOverrideRequest, x_user_id: CurrentUserId
):
    """Set or clear the current user's override for one feature."""
    try:
        features = await set_feature_override(x_user_id, key, request.enabled)
    except UnknownFeatureError:
        raise HTTPException(status_code=404, detail=f"Unknown feature: {key}")
    except FeatureSetByOrganizationError:
        raise HTTPException(
            status_code=403,
            detail=f"Feature is set by your organization: {key}",
        )
    except FeatureNotOverridableError:
        raise HTTPException(
            status_code=403,
            detail=f"Feature gate does not accept user overrides: {key}",
        )
    except FeatureOffFailed:
        raise HTTPException(
            status_code=500,
            detail=f"Could not turn off feature: {key}",
        )
    return FeatureListResponse(features=features)


@contextmanager
def _grant_refusals(key: str) -> Iterator[None]:
    try:
        yield
    except UnknownFeatureError:
        raise HTTPException(status_code=404, detail=f"Unknown feature: {key}") from None
    except UnknownUserError:
        raise HTTPException(status_code=404, detail="User not found") from None
    except FeatureNotGrantedError:
        raise HTTPException(
            status_code=409, detail=f"Feature is not given user by user here: {key}"
        ) from None
    except FeatureOffFailed:
        raise HTTPException(
            status_code=500, detail=f"Could not turn off feature: {key}"
        ) from None


@router.get("/features/{key}/grants", dependencies=[ServiceCaller])
async def get_feature_grants(key: str) -> FeatureGrantsResponse:
    """Everyone given a ``grant`` feature by name, not those an organization gives it."""
    with _grant_refusals(key):
        return FeatureGrantsResponse(user_ids=await list_feature_grants(key))


@router.put("/features/{key}/grants/{user_id}", status_code=204, dependencies=[ServiceCaller])
async def put_feature_grant(key: str, user_id: str) -> None:
    """Give one user a ``grant`` feature, from their next request on."""
    with _grant_refusals(key):
        await set_feature_grant(user_id, key, True)


@router.delete("/features/{key}/grants/{user_id}", status_code=204, dependencies=[ServiceCaller])
async def delete_feature_grant(key: str, user_id: str) -> None:
    """Take a ``grant`` feature back from one user. Without ``computer_sizes``,
    a computer their plan does not open by name goes back to Small, its files
    kept, when it next starts."""
    with _grant_refusals(key):
        await set_feature_grant(user_id, key, False)
