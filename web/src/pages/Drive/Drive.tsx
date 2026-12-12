import { useNavigate, useSearchParams } from 'react-router';
import { useIsMobile } from '@/hooks/useIsMobile';
import { driveHref, readDriveLocation, type DriveLocation } from '@/lib/driveLinks';
import { KnowledgeBaseView } from '@/pages/Knowledge/KnowledgeBaseView';
import { isKnowledgeBase } from '@/types/drive';
import { DriveView } from './DriveView';
import { useDriveMove } from './useDriveMove';
import { useDriveSpace } from './driveSpaces';

/**
 * /drive: the person's window onto the files their agent works in. The place
 * in view is the URL, so a link from a chat, a tool row or another tab opens
 * the same place; a move to another place is drawn as one motion
 * (useDriveMove), and a correction replaces the address it corrects. A
 * knowledge base in view is read in its own view, which keeps its place
 * (`?entry=`) itself; only its trash, its managers', is the Drive's.
 */
function Drive() {
  const routerNavigate = useNavigate();
  const [params] = useSearchParams();
  const mobile = useIsMobile();
  const loc = readDriveLocation(params);
  const { here } = useDriveSpace(loc.space);
  const move = useDriveMove({ space: here.ref, at: loc, mobile });
  const navigate = (to: DriveLocation, { replace = false }: { replace?: boolean }) => {
    const href = driveHref(to);
    if (replace) routerNavigate(href, { replace: true });
    else move(to, href);
  };
  if (here.space && isKnowledgeBase(here.space) && !loc.trash) {
    return <KnowledgeBaseView key={here.space.id} space={here.space} />;
  }
  return (
    <DriveView
      loc={loc}
      navigate={navigate}
      host="page"
      single={mobile}
      stale={params.has('history')}
    />
  );
}

export default Drive;
