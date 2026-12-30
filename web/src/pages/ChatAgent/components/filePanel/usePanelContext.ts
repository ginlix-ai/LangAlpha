import type { ContextPayload } from '@/components/ui/chat-input.types';
import { useStableHandler } from '@/hooks/useStableHandler';
import { otherWorkspacePath, type ComputerFolders } from '../../utils/agentPaths';

/** `ctx` with the file it came from named by `name`; one from no file is itself. */
function renamed(ctx: ContextPayload, name: (path: string) => string): ContextPayload {
  switch (ctx.kind) {
    case 'file':
      return { ...ctx, path: name(ctx.path) };
    case 'quote':
      return ctx.from.kind === 'file' ? { ...ctx, from: { ...ctx.from, path: name(ctx.from.path) } } : ctx;
    case 'chip':
      return ctx.source === 'range' ? { ...ctx, path: name(ctx.path) } : ctx;
    default:
      return ctx;
  }
}

/**
 * Hands the composer what the panel adds. The panel names a file from the
 * workspace it shows, and the agent reads a path from its own folder, so one
 * in another workspace (`otherId`) goes by the path that reaches it there.
 */
export function usePanelContext(
  add: (ctx: ContextPayload) => void,
  { otherId, folders }: { otherId: string | null; /** The view's own. */ folders: ComputerFolders | null },
): (ctx: ContextPayload) => void {
  return useStableHandler((ctx: ContextPayload) => {
    add(otherId ? renamed(ctx, (path) => otherWorkspacePath(otherId, path, folders)) : ctx);
  });
}
