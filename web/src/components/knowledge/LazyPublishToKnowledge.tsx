import { lazy, Suspense } from 'react';
import { withCopy } from '@/i18n';
import type { PublishToKnowledgeProps } from './PublishToKnowledgeDialog';

const Dialog = lazy(withCopy(() => import('./PublishToKnowledgeDialog'), ['drive', 'knowledge']));

/** The publish dialog, its code and copy loaded once it is first asked for. */
export function PublishToKnowledge(props: PublishToKnowledgeProps) {
  return (
    <Suspense fallback={null}>
      <Dialog {...props} />
    </Suspense>
  );
}
