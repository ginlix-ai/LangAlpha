import type { LoaderMeta } from './marketProtocol';

/** What a served series is on: a new revision or adjustment basis means the
 *  server rebuilt its history rather than extending it. */
export interface SeriesBasis {
  revision?: number;
  priceTreatment?: string;
}

export function basisOf(meta: Partial<LoaderMeta>): SeriesBasis {
  return { revision: meta.revision, priceTreatment: meta.priceTreatment };
}

function differs<T>(a: T | undefined, b: T | undefined): boolean {
  return a != null && b != null && a !== b;
}

/** A side that does not say proves nothing: an older backend's load carries no revision. */
export function isRebuilt(known: SeriesBasis, served: SeriesBasis): boolean {
  return differs(known.revision, served.revision) || differs(known.priceTreatment, served.priceTreatment);
}

/** *primary* where it says, *fallback* where it does not. */
export function fillBasis(primary: SeriesBasis, fallback: SeriesBasis): SeriesBasis {
  return {
    revision: primary.revision ?? fallback.revision,
    priceTreatment: primary.priceTreatment ?? fallback.priceTreatment,
  };
}
