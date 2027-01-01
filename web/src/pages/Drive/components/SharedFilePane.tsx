import { useEffect, useEffectEvent } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { useQuery } from '@tanstack/react-query';
import { Copy, Download, MoreHorizontal } from 'lucide-react';
import { apiErrorStatus } from '@/api/errors';
import { linkOpensQuery, type LinkOpens } from '@/api/linkOpens';
import type { SharedFileRef } from '@/api/sharedWithMe';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useIsMobile } from '@/hooks/useIsMobile';
import { useSharedWithMe, useSharedWithMeChanges } from '@/hooks/useSharedWithMe';
import { placeHref, sharedLinkPlace } from '@/lib/sharedLinks';
import type { SharedPublicFileMetadata } from '@/pages/SharedChat/api';
import { SharedVersion } from '@/pages/SharedChat/SharedVersion';
import { useSharedVersion } from '@/pages/SharedChat/useSharedVersion';
import { useShareMetadata } from '@/pages/SharedChat/useShareMetadata';
import { useDriveContext } from '../driveContext';
import { DriveLoading } from './DriveLoading';
import { EntryGlyph } from './EntryGlyph';
import { EntryName } from './EntryName';
import { BackButton, ClosePane, ICON_BUTTON, PaneAction } from './PaneFrame';
import { PaneProblem } from './PaneProblem';
import { SharedLinkItems } from './SharedLinkItems';

/** "Shared by Mei with Acme · View only". */
function accessLine(t: TFunction, { audience, audience_name: named, shared_by: by }: LinkOpens): string {
  const how = audience === 'public' ? t('drive:shared.publicLink')
    : by && named ? t('drive:shared.byWith', { by, named })
    : by ? t('drive:shared.by', { by })
    : t('drive:shared.with', { named: named ?? t('drive:spaces.organization') });
  return `${how} · ${t('drive:shared.viewOnly')}`;
}

function Frame({ name, meta, mobile, actions, children }: {
  name: string;
  meta: string;
  mobile: boolean;
  actions?: React.ReactNode;
  children: React.ReactNode;
}) {
  const { t } = useTranslation();
  const { back, pageAction } = useDriveContext();
  return (
    <section className="drive-file" aria-label={name || t('drive:pane.label')}>
      <div className="drive-file-top">
        <div className="drive-file-head">
          {mobile && <BackButton label={t('drive:shared.back')} onClick={back} />}
          {name && <EntryGlyph name={name} className="drive-file-glyph" />}
          <div className="drive-file-title">
            <div className="drive-file-name-row">
              <h2 className="drive-file-name">{name ? <EntryName name={name} /> : ' '}</h2>
            </div>
            {/* The line is there before it is known, so the header never grows under the reader. */}
            <p className="drive-file-meta" title={meta || undefined}>{meta || ' '}</p>
          </div>
          <div className="drive-file-actions">
            {actions}
            {pageAction}
            {!mobile && <ClosePane label={t('drive:pane.closeFile')} />}
          </div>
        </div>
      </div>
      <div className="drive-file-body">{children}</div>
    </section>
  );
}

function Shown({ file, meta, metadata, mobile, onStale }: {
  file: SharedFileRef;
  meta: string;
  metadata: SharedPublicFileMetadata;
  mobile: boolean;
  onStale: () => void;
}) {
  const { t } = useTranslation();
  const { ask } = useDriveContext();
  const { code, name } = file;
  const version = useSharedVersion(metadata, onStale);
  // By the screen, not the layout: a chat's narrow panel has room for the words.
  const phone = useIsMobile();
  return (
    <Frame
      name={name}
      meta={meta}
      mobile={mobile}
      actions={(
        <>
          <PaneAction icon={Copy} label={t('drive:saveShared.submit')} compact={phone} onClick={() => ask.saveShared(file)} />
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button type="button" variant="ghost" size="icon-xs" className={ICON_BUTTON} aria-label={t('drive:actions.more', { name })}>
                <MoreHorizontal className="h-4 w-4" aria-hidden="true" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              {/* A page downloads as its HTML alone, without what it uses: a copy brings all of it. */}
              {!version.isHtml && (
                <DropdownMenuItem onSelect={version.download} disabled={version.downloading}>
                  <Download className="h-3.5 w-3.5" aria-hidden="true" />
                  {t('drive:actions.download')}
                </DropdownMenuItem>
              )}
              <SharedLinkItems file={file} open parts={{ Item: DropdownMenuItem, Separator: DropdownMenuSeparator }} />
            </DropdownMenuContent>
          </DropdownMenu>
        </>
      )}
    >
      <SharedVersion code={code} metadata={metadata} version={version} title={name} onStale={onStale} />
    </Frame>
  );
}

/**
 * A file shared with the person by link, open beside the list of them: the
 * version its link shows, to read and to save a copy of, never to change. A
 * link to what they reach themselves goes on to where it lives, and one to a
 * chat or an app to its own page; from a chat's panel only within the Drive,
 * since anywhere else would take the chat away. Opening it puts it on the list; a link
 * stopped meanwhile takes it away and says so.
 */
export function SharedFilePane({ code, mobile }: { code: string; mobile: boolean }) {
  const { t } = useTranslation();
  const { openRoute, host } = useDriveContext();
  const opens = useQuery(linkOpensQuery(code));
  const metadata = useShareMetadata(code);
  const { data: list } = useSharedWithMe();
  const { opened, reread } = useSharedWithMeChanges();

  const link = opens.data;
  // This pane is where a file shared with them opens, and it is only shown with a Drive.
  const place = link && sharedLinkPlace(code, link, true);
  const elsewhere = !link || place?.kind === 'shared' ? null : place ? placeHref(place) : `/shared/${code}`;
  const leaves = !!elsewhere && (host === 'page' || place?.kind === 'drive');
  const leave = useEffectEvent(() => {
    if (elsewhere) openRoute(elsewhere, { replace: true });
  });
  useEffect(() => {
    if (leaves) leave();
  }, [leaves, elsewhere]);

  const version = metadata.data?.kind === 'file' && metadata.data.access === 'public' ? metadata.data : null;
  const showing = !!version && !!link && !elsewhere;
  const gone = !!metadata.refused || (opens.isError && apiErrorStatus(opens.error) === 404);
  // A note that fails changes nothing on screen: the next open sends it again.
  const note = useEffectEvent(() => void opened(code).catch(() => undefined));
  useEffect(() => {
    if (showing) note();
  }, [showing, code]);
  const stopped = useEffectEvent(() => void reread());
  useEffect(() => {
    if (gone) stopped();
  }, [gone]);

  const name = link?.name ?? list?.files.find((f) => f.code === code)?.name ?? version?.name ?? '';
  const meta = link && !gone ? accessLine(t, link) : '';
  if (gone) return <Frame name={name} meta="" mobile={mobile}><PaneProblem line={t('drive:shared.gone')} /></Frame>;
  if (showing) return <Shown file={{ code, name }} meta={meta} metadata={version} mobile={mobile} onStale={metadata.refetch} />;
  if (elsewhere && !leaves) {
    return <Frame name={name} meta="" mobile={mobile}><PaneProblem line={t('drive:shared.elsewhere')} onOpen={() => openRoute(elsewhere)} /></Frame>;
  }
  const retry = () => {
    if (opens.isError) void opens.refetch();
    if (metadata.failed) metadata.refetch();
  };
  return (
    <Frame name={name} meta={meta} mobile={mobile}>
      {opens.isError || metadata.failed ? <PaneProblem line={t('drive:errors.loadFailed')} onRetry={retry} /> : <DriveLoading />}
    </Frame>
  );
}
