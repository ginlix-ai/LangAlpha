const MEMORY = [2, 4, 8, 12, 16, 24, 32, 48, 64, 96, 128, 192, 256, 384, 512];
const CORES = [1, 2, 4, 6, 8, 12, 16, 24, 32, 48, 64, 96, 128];

/** The steps below what there is, with the one chosen, which may have come from elsewhere. */
function below(steps: number[], all: number | null, chosen: number | null): number[] {
  const offered = all === null ? steps : steps.filter((n) => n < all);
  return chosen === null || offered.includes(chosen) ? offered : [...offered, chosen].sort((a, b) => a - b);
}

export const memoryChoices = (all: number | null, chosen: number | null) => below(MEMORY, all, chosen);
export const coreChoices = (all: number | null, chosen: number | null) => below(CORES, all, chosen);
