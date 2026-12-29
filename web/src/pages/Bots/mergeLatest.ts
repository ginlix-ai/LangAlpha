/** The most pairs of lines compared, about 16 MB: past it, a file changed all
 *  over holds what each side made of it, for the person to settle. */
const MAX_PAIRS = 4_000_000;

/** For each line of `from`, the line of `to` it still is, or -1: the longest
 *  run of lines both hold in one order. */
function matched(from: string[], to: string[]): number[] {
  const at = new Array<number>(from.length).fill(-1);
  // What both begin and end with is most of the file, and needs no search.
  let start = 0;
  while (start < from.length && start < to.length && from[start] === to[start]) at[start] = start++;
  let rows = from.length - start;
  let cols = to.length - start;
  while (rows && cols && from[start + rows - 1] === to[start + cols - 1]) at[start + --rows] = start + --cols;
  if (rows * cols > MAX_PAIRS) return at;
  const same = (i: number, j: number) => from[start + i] === to[start + j];
  const width = cols + 1;
  const longest = new Uint32Array((rows + 1) * width);
  for (let i = rows - 1; i >= 0; i--) {
    for (let j = cols - 1; j >= 0; j--) {
      longest[i * width + j] = same(i, j)
        ? longest[(i + 1) * width + j + 1] + 1
        : Math.max(longest[(i + 1) * width + j], longest[i * width + j + 1]);
    }
  }
  for (let i = 0, j = 0; i < rows && j < cols;) {
    if (same(i, j)) at[start + i++] = start + j++;
    else if (longest[(i + 1) * width + j] >= longest[i * width + j + 1]) i++;
    else j++;
  }
  return at;
}

interface Line {
  text: string;
  /** The heading it stands under. */
  heading: Line | null;
  /** Its line in the text both began from; null for one this side added. */
  was: number | null;
}

/** One side's lines, and what it added before each line of `base`. */
function sideOf(base: string[], text: string[]) {
  const at = matched(base, text);
  const was = new Map(at.flatMap((j, i) => (j < 0 ? [] : [[j, i] as const])));
  const added: Line[][] = Array.from({ length: base.length + 1 }, () => []);
  const kept: (Line | undefined)[] = [];
  let heading: Line | null = null;
  let next = 0;
  text.forEach((words, j) => {
    const line: Line = { text: words, heading, was: was.get(j) ?? null };
    if (line.was === null) {
      added[next].push(line);
    } else {
      kept[line.was] = line;
      next = line.was + 1;
    }
    if (/^#{1,6}\s/.test(words)) heading = line;
  });
  return { added, kept };
}

// A textarea hands back "\n" whatever break the file has.
const linesOf = (text: string) => text.split(/\r\n|\r|\n/);

/** `draft`, begun from `read`, with what `latest` has done since: a line
 *  either dropped goes, and what each added stays where it was put. A line
 *  both changed is there twice, for the person to settle, and one added under
 *  a heading the other dropped brings the heading back. */
export function mergeLatest(draft: string, read: string, latest: string): string {
  const base = linesOf(read);
  const mine = sideOf(base, linesOf(draft));
  const theirs = sideOf(base, linesOf(latest));
  const merged: string[] = [];
  const placed = new Set<Line | number>();

  const place = (line: Line) => {
    merged.push(line.text);
    placed.add(line.was ?? line);
  };
  const add = (line: Line) => {
    const { heading } = line;
    if (heading && line.text.trim() && !placed.has(heading.was ?? heading)) place(heading);
    place(line);
  };

  for (let i = 0; i <= base.length; i++) {
    mine.added[i].forEach(add);
    // The same words added by both, in the same place, are there once.
    const same = mine.added[i].map((l) => l.text);
    for (const line of theirs.added[i]) {
      const twin = line.text.trim() ? same.indexOf(line.text) : -1;
      if (twin < 0) add(line);
      else same.splice(twin, 1);
    }
    const line = mine.kept[i];
    if (line && theirs.kept[i]) place(line);
  }
  return merged.join('\n');
}
