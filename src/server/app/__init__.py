"""
FastAPI application entry point with router registration.
"""

import gc

# Nearly everything the app's modules make as they load lives as long as the
# process, so the collector's hundreds of passes over a heap that only grows
# free next to nothing. A larger young generation leaves a few dozen. Not off
# altogether: the garbage the imports do make would cost the process about
# 60 MB for good.
_thresholds = gc.get_threshold()
gc.set_threshold(50_000, *_thresholds[1:])
try:
    from src.server.app.setup import app
finally:
    gc.set_threshold(*_thresholds)

__all__ = ["app"]
