/** A node of the parsed markdown, as far as this pass reads one. */
interface Node {
  type: string;
  value?: string;
  children?: Node[];
}

/**
 * Turn back into text an inline formula that remark-math closed on an
 * escaped dollar.
 *
 * Inside math a backslash escapes nothing, so `$股票代码 … 约 \$0.0004` opens at
 * the first dollar and closes at the `\$`, and the formula ends in a lone
 * backslash that KaTeX cannot parse and paints red as source. It was never a
 * formula, so it reads as the text it was written as. This runs on the parsed
 * tree, after remark-math, so each formula is already bound to its own list
 * item, table cell or paragraph, as a scan of the source would have to redo.
 */
export function remarkLooseDollars() {
  return (tree: Node) => {
    restore(tree);
  };
}

function restore(node: Node): void {
  if (!node.children) return;
  node.children = node.children.map((child) => {
    if (child.type === 'inlineMath' && endsInLoneBackslash(child.value ?? '')) {
      return { type: 'text', value: `$${(child.value ?? '').slice(0, -1)}$` };
    }
    restore(child);
    return child;
  });
}

/** `\\` is a line break in TeX; one backslash more has nothing to escape. */
function endsInLoneBackslash(value: string): boolean {
  let run = 0;
  while (value[value.length - 1 - run] === '\\') run++;
  return run % 2 === 1;
}
