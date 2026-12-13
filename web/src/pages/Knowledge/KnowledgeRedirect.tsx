import { Navigate, useLocation } from 'react-router';
import PageLoading from '@/components/PageLoading/PageLoading';
import { useKnowledgeBases } from '@/hooks/useKnowledge';

/**
 * The knowledge base page's former addresses (`/knowledge`, and before it the
 * organization library's `/library`). A base is a space of the Drive, so the
 * address goes there whole, the base and entry it names included; one that
 * names no base opens the first listed, the organization's, or with none the
 * person's own Drive. Its own chunk, since reading the bases would put the
 * knowledge client on first paint.
 */
export default function KnowledgeRedirect() {
  const { search, hash } = useLocation();
  const params = new URLSearchParams(search);
  const named = !!params.get('space');
  const { bases, isPending } = useKnowledgeBases(!named);
  if (named) return <Navigate to={`/drive${search}${hash}`} replace />;
  if (isPending) return <PageLoading variant="pane" />;
  const first = bases?.[0];
  if (!first) return <Navigate to="/drive" replace />;
  params.set('space', first.id);
  return <Navigate to={`/drive?${params.toString()}${hash}`} replace />;
}
