import { lazy, Suspense } from 'react';
import { useCanPublishKnowledge } from '@/hooks/useKnowledge';
import { withCopy } from '@/i18n';
import type { KnowledgeTarget } from '@/types/knowledge';

const Row = lazy(withCopy(() => import('./KnowledgeShareRow'), ['drive', 'knowledge', 'mcp']));

/**
 * A conversation's way into a knowledge base in its share panel, shown only
 * to someone who may publish to one; its code and copy load once it shows.
 */
export function KnowledgePublishRow({ target, workspaceId = null }: { target: KnowledgeTarget; workspaceId?: string | null }) {
  const can = useCanPublishKnowledge();
  if (!can) return null;
  return (
    <Suspense fallback={null}>
      <Row target={target} workspaceId={workspaceId} />
    </Suspense>
  );
}
