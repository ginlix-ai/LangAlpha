import React, { useId, useState } from 'react';
import { PACK_TAB_BODIES, packTabKind } from '@/lib/packTabs';

/**
 * The kind's body on a state of its own, opened from the ask with no tab
 * before it (`PackTabKind.open`). Mounted once per ask, and only for one that
 * is offered (`packTabOffered`), so the kind has a body and opens the ask. A
 * move to another view of the kind (`onRetarget`) has no other tab to fold
 * into, so it is a change like any other.
 */
export function PackTabEmbedBody({ kind, ask, workspaceId = '', active }: {
  kind: string;
  ask: object;
  workspaceId?: string;
  active: boolean;
}): React.ReactElement {
  const tabId = useId();
  const [spec, setSpec] = useState(() => packTabKind(kind)!.open(ask, null, workspaceId || undefined));
  const Body = PACK_TAB_BODIES[kind];
  return (
    <Body
      spec={spec}
      tabId={tabId}
      workspaceId={workspaceId}
      onChange={setSpec}
      onRetarget={setSpec}
      onAddContext={null}
      onOpenPage={null}
      commentUi={null}
      active={active}
      fixedView
    />
  );
}
