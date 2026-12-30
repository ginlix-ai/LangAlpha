import { useEffect, useId, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import type { ResolvedTheme } from '@/contexts/ThemeContext';
import { importAgain } from '@/lib/importAgain';

interface MermaidDiagramProps {
  code: string;
  /** Taken from the caller: an export draws for paper whatever the app's theme. */
  theme: ResolvedTheme;
  /** Shown until the diagram is drawn, and for good if it cannot be. */
  fallback: ReactNode;
}

// Mermaid is a large dependency few threads use, so it loads with the first
// fence that asks for it. The result is a picture: labels are drawn as SVG text,
// so markup the model wrote in one shows as written, and `inert` takes every
// link out of reach, since a click there would skip what a link in the message
// gets.
// A fence drawn after a failed load asks again (lib/importAgain.ts).
const importMermaid = importAgain(() => import('mermaid'));

export default function MermaidDiagram({ code, theme, fallback }: MermaidDiagramProps): ReactNode {
  const { t } = useTranslation();
  const id = `mermaid-${useId().replace(/[^a-zA-Z0-9]/g, '')}`;
  const [drawn, setDrawn] = useState<{ code: string; svg: string | null } | null>(null);

  useEffect(() => {
    let cancelled = false;
    void (async () => {
      const { default: mermaid } = await importMermaid();
      mermaid.initialize({
        startOnLoad: false,
        securityLevel: 'strict',
        theme: theme === 'light' ? 'neutral' : 'classic-dark',
        // Plain colours: the default writes relative ones, which older browsers
        // cannot read, and a change of theme draws again anyway.
        output: { cssVariables: false },
      });
      const { svg } = await mermaid.render(id, code);
      if (!cancelled) setDrawn({ code, svg });
    })().catch(() => { if (!cancelled) setDrawn({ code, svg: null }); });
    return () => { cancelled = true; };
  }, [code, id, theme]);

  const pending = drawn?.code !== code;
  if (pending || drawn.svg === null) {
    // An export waits for this mark to go (diagramsDrawn.ts).
    return <div data-diagram-pending={pending ? '' : undefined} style={{ display: 'contents' }}>{fallback}</div>;
  }
  return (
    <div className="markdown-mermaid" role="img" aria-label={t('chatView:chat.diagram')}>
      <div inert dangerouslySetInnerHTML={{ __html: drawn.svg }} />
    </div>
  );
}
