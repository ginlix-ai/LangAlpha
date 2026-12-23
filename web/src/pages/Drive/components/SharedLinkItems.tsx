import { useTranslation } from 'react-i18next';
import { Link2, ListX } from 'lucide-react';
import type { SharedFileRef } from '@/api/sharedWithMe';
import { copyWithToast } from '@/lib/clipboard';
import { shareLinkHref } from '@/pages/ChatAgent/utils/api/shareLinks';
import { useDriveContext } from '../driveContext';
import { useRemoveShared } from '../useRemoveShared';
import type { MenuParts } from './EntryMenuItems';

/** The end of every menu of a file shared with the person: its link, and taking it off their list, which closes it where it is `open`. */
export function SharedLinkItems({ file, open, parts: { Item, Separator } }: { file: SharedFileRef; open: boolean; parts: MenuParts }) {
  const { t } = useTranslation();
  const { go } = useDriveContext();
  const remove = useRemoveShared();
  return (
    <>
      <Item onSelect={() => copyWithToast(shareLinkHref(file.code), t('nav.linkCopied'), t('nav.copyLinkFailed'))}>
        <Link2 className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:shared.copyLink')}
      </Item>
      <Separator />
      <Item
        onSelect={() => {
          if (open) go({ shared: true });
          remove(file);
        }}
      >
        <ListX className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:shared.remove')}
      </Item>
    </>
  );
}
