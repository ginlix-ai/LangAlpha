import { Link2 } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { useDriveLinkMark } from '@/hooks/useDriveLinks';
import type { DriveEntry, DriveLinkMark } from '@/types/drive';
import { useDriveContext } from '../driveContext';

const SAID: Record<DriveLinkMark['audience'], string> = {
  public: 'drive:link.sharedPublic',
  organization: 'drive:link.sharedOrganization',
  team: 'drive:link.sharedTeam',
};

/** Beside a file shared by link, in a list or its header: who it opens to as its title, and a press opens the link's dialog. */
export function SharedMarker({ entry }: { entry: DriveEntry }) {
  const { t } = useTranslation();
  const { here: { ref: space, allows }, ask } = useDriveContext();
  const mark = useDriveLinkMark(allows.change ? space : null, entry.id);
  if (!mark) return null;
  const said = t(SAID[mark.audience]);
  return (
    <button
      type="button"
      className="drive-comment-marker tap-target"
      title={said}
      data-testid={`drive-shared-marker-${entry.id}`}
      onClick={(e) => {
        // Not the row's own open, which it sits in.
        e.stopPropagation();
        ask.share(entry);
      }}
    >
      <span className="sr-only">{said}</span>
      <span className="drive-comment-marker-glyph" aria-hidden="true">
        <Link2 className="h-3 w-3" />
      </span>
    </button>
  );
}
