/** The files a refusal names, in a list that scrolls in itself: there can be
 *  twenty, and the dialog's buttons are under them. */
export function RefusedFiles({ lines }: { lines: string[] }) {
  if (lines.length === 0) return null;
  return (
    <ul tabIndex={0} className="mt-1.5 max-h-[110px] list-disc overflow-y-auto pl-5 font-mono break-all text-(--color-text-secondary)">
      {lines.map((line) => <li key={line}>{line}</li>)}
    </ul>
  );
}
