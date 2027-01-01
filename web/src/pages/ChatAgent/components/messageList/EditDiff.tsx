import React from 'react';

interface EditDiffProps {
  oldStr: string;
  newStr: string;
}

/** The two-tone old/new block under an Edit row. Lines, not a real diff: the
 *  tool sends exactly the text it replaced and the text it wrote. */
export function EditDiff({ oldStr, newStr }: EditDiffProps): React.ReactElement {
  return (
    <div className="rounded overflow-hidden" style={{ fontSize: '0.75rem', border: '1px solid var(--color-border-muted)' }}>
      {oldStr && <DiffHalf text={oldStr} tone="loss" sign="&minus;" />}
      {newStr && <DiffHalf text={newStr} tone="profit" sign="+" />}
    </div>
  );
}

function DiffHalf({ text, tone, sign }: { text: string; tone: 'loss' | 'profit'; sign: string }): React.ReactElement {
  return (
    <div style={{ backgroundColor: `var(--color-${tone}-soft)` }}>
      {text.split('\n').map((line, i) => (
        <div key={i} className="flex" style={{ minHeight: '20px' }}>
          <span
            className="shrink-0 select-none text-right px-2"
            style={{ color: `var(--color-${tone}-muted)`, width: '20px', userSelect: 'none' }}
          >{sign}</span>
          <pre className="flex-1 font-mono whitespace-pre-wrap break-all m-0 pr-2" style={{ color: `var(--color-${tone})` }}>
            {line}
          </pre>
        </div>
      ))}
    </div>
  );
}
