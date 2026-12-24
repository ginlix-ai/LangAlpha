"""User-facing feature flags: discovery and per-user opt-in/out.

The catalog and resolution semantics live in ``src/config/features.py``;
this router only exposes the resolved per-user state and validates writes.
"""

from dataclasses import asdict

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.config.product import get_product
from src.packs import load_packs
from src.server.services.features import (
    FeatureNotOverridableError,
    FeatureOffFailed,
    FeatureSetByOrganizationError,
    FeatureState,
    UnknownFeatureError,
    list_user_features,
    set_feature_override,
)
from src.server.utils.api import CurrentUserId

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
