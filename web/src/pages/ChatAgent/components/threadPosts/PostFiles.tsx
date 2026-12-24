/**
 * A group chat post's files, under its words in the writer's column or in a
 * file's comment card (`spotStores`): images as thumbnails that open in the
 * lightbox, any other file as a compact chip (its name, its kind and size)
 * that opens it in a new tab where a browser shows it and saves it
 * otherwise, or in the group chat's panel where one takes it
 * (`PostFileOpenContext`). A file sent from here draws from the copy
 * this browser holds, so the message shows it before the server has it.
 */
import { createElement, useContext, useEffect, useEffectEvent, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import { File as FileIcon, ImageIcon } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import { toast } from '@/components/ui/use-toast';
import { useLocale } from '@/hooks/useLocale';
import { useObjectUrl } from '@/hooks/useObjectUrl';
import { formatBytes } from '@/lib/format';
import { cn } from '@/lib/utils';
import type { ThreadPost, ThreadPostFile } from '@/types/bots';
import ImageLightbox from '../ImageLightbox';
import { fileExtension, fileKind, fileKindIcon } from '../../utils/filePaths';
import {
  isPostImage, openPostFile, postFileContentQuery, postFileLinkQuery, prefetchPostFile, type PostFileRef,
} from './postFileLinks';
import { PostFileOpenContext } from './postFileOpen';

/** How far outside the list's view a file starts reading its link. */
const NEAR_VIEW = '200px';

/** True once the element has come near the view, and from then on. */
function useNearView<T extends Element>(): [React.RefCallback<T>, boolean] {
  const [node, setNode] = useState<T | null>(null);
  const [near, setNear] = useState(false);
  useEffect(() => {
    if (!node || near) return;
    const observer = new IntersectionObserver((entries) => {
      if (entries.some((e) => e.isIntersecting)) setNear(true);
    }, { rootMargin: NEAR_VIEW });
    observer.observe(node);
    return () => observer.disconnect();
  }, [node, near]);
  return [setNode, near];
}

export function PostFiles({ threadId, postId, post, files, localFiles, end = false, openable = true, className }: {
  threadId: string;
  /** The post itself, where a panel may open its files in tabs. */
  post?: ThreadPost | null;
  /** Null while the post has no id of the server's yet. */
  postId: string | null;
  files: readonly ThreadPostFile[] | undefined;
  /** This browser's copies, by file id: the files of a send from here. */
  localFiles?: ReadonlyMap<string, File> | null;
  /** At the end of the row: the reader's own message. */
  end?: boolean;
  /** False where the reader cannot read the chat's files (a share): names only. */
  openable?: boolean;
  className?: string;
}) {
  if (!files?.length) return null;
  const refs = files.map((file): PostFileRef & { readable: boolean } => {
    const local = localFiles?.get(file.file_id) ?? null;
    return { threadId, postId: postId ?? '', file, local, readable: !!local || (openable && !!postId) };
  });
  const images = refs.filter((r) => isPostImage(r.file) && r.readable);
  const others = refs.filter((r) => !images.includes(r));
  return (
    <div data-post-files="" className={cn('flex min-w-0 max-w-full flex-col gap-1.5', end ? 'items-end' : 'items-start', className)}>
      {images.length > 0 && (
        <div className={cn('flex max-w-full flex-wrap gap-1.5', end && 'justify-end')}>
          {images.map((r) => <PostImage key={r.file.file_id} fileRef={r} single={images.length === 1} />)}
        </div>
      )}
      {others.length > 0 && (
        <div className={cn('flex max-w-full flex-wrap gap-1.5', end && 'justify-end')}>
          {others.map((r) => <PostFileChip key={r.file.file_id} fileRef={r} readable={r.readable} post={postId ? post ?? null : null} />)}
        </div>
      )}
    </div>
  );
}

/**
 * Where an image is drawn from: this browser's copy, the signed link, or the
 * bytes behind a link without one. The first link drawn stays while it is on
 * screen, so a link read again never redraws the picture.
 */
function useImageSrc(fileRef: PostFileRef) {
  const qc = useQueryClient();
  const localUrl = useObjectUrl(fileRef.local ?? null);
  const remote = !fileRef.local;
  const link = useQuery({ ...postFileLinkQuery(fileRef, false), enabled: remote });
  const viaContent = remote && link.data?.url === null;
  const content = useQuery({ ...postFileContentQuery(fileRef), enabled: viaContent });
  const contentUrl = useObjectUrl(viaContent ? content.data : null);
  const [pinned, setPinned] = useState<string | null>(null);
  const latest = link.data?.url ?? null;
  if (remote && latest && !pinned) setPinned(latest);
  const retried = useRef(false);
  const onError = () => {
    // One read again, for a link that ran out before the picture loaded.
    if (!remote || !pinned || retried.current) return;
    retried.current = true;
    setPinned(null);
    void qc.invalidateQueries({ queryKey: postFileLinkQuery(fileRef, false).queryKey });
  };
  const failed = remote && (link.isError || content.isError);
  return { src: localUrl ?? pinned ?? contentUrl, failed, onError };
}

function PostImage({ fileRef, single }: { fileRef: PostFileRef; single: boolean }) {
  const { t } = useTranslation();
  const { src, failed, onError } = useImageSrc(fileRef);
  const [open, setOpen] = useState(false);
  const { name } = fileRef.file;
  return (
    <>
      <button
        type="button"
        onClick={(e) => { e.stopPropagation(); if (src) setOpen(true); }}
        aria-label={t('chatView:chat.composer.attachment.preview', { name })}
        title={name}
        className={cn(
          'relative shrink-0 overflow-hidden rounded-md border border-(--color-border-muted) bg-(--color-bg-elevated) outline-hidden focus-visible:ring-2 focus-visible:ring-ring',
          single ? 'h-40 w-60 max-w-full' : 'h-28 w-28',
          src ? 'cursor-zoom-in' : 'cursor-default',
        )}
        data-testid="post-image"
      >
        {src ? (
          <img src={src} alt={name} loading="lazy" className="h-full w-full object-cover" onError={onError} draggable={false} />
        ) : (
          <span className="flex h-full w-full flex-col items-center justify-center gap-1.5 px-2 text-(--color-text-tertiary)">
            <ImageIcon aria-hidden className="h-5 w-5 text-(--color-icon-muted)" />
            {failed && <span className="w-full truncate text-center text-[0.6875rem]">{name}</span>}
          </span>
        )}
      </button>
      {src && <ImageLightbox src={src} fileName={name} open={open} onClose={() => setOpen(false)} />}
    </>
  );
}

function PostFileChip({ fileRef, readable, post }: { fileRef: PostFileRef; readable: boolean; post: ThreadPost | null }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const qc = useQueryClient();
  const openInPanel = useContext(PostFileOpenContext);
  const [watch, near] = useNearView<HTMLButtonElement>();
  const [busy, setBusy] = useState(false);
  const { file } = fileRef;
  const kind = fileKind(file.name);
  const ext = fileExtension(file.name).toUpperCase();
  const meta = [ext, file.size > 0 ? formatBytes(file.size, locale) : ''].filter(Boolean).join(' · ');
  const icon = createElement(kind ? fileKindIcon(kind) : FileIcon, { 'aria-hidden': true, className: 'h-4 w-4 shrink-0 text-(--color-icon-muted)' });

  // Read ahead once in view, so a press opens at once.
  const remote = readable && !fileRef.local;
  const readAhead = useEffectEvent(() => prefetchPostFile(qc, fileRef));
  useEffect(() => {
    if (remote && near) readAhead();
  }, [remote, near]);

  const body = (
    <>
      {busy ? <Loader size={16} label={t('chatView:chat.composer.attachment.saving')} className="shrink-0" /> : icon}
      <span className="flex min-w-0 flex-col items-start text-start">
        <span className="max-w-full truncate text-sm leading-5 text-(--color-text-primary)">{file.name}</span>
        {meta && <span className="max-w-full truncate text-xs leading-4 text-(--color-text-tertiary) tabular-nums">{meta}</span>}
      </span>
    </>
  );
  const shape = 'flex min-w-0 max-w-[min(100%,18rem)] items-center gap-2 rounded-lg border border-(--color-border-muted) bg-(--color-bg-card) px-2.5 py-1.5';
  if (!readable) {
    return <span className={shape} title={file.name} data-testid="post-file">{body}</span>;
  }
  return (
    <button
      ref={watch}
      type="button"
      title={file.name}
      aria-label={t('bots:postFiles.open', { name: file.name })}
      aria-busy={busy || undefined}
      className={cn(shape, 'transition-colors hover:bg-(--color-bg-hover) outline-hidden focus-visible:ring-2 focus-visible:ring-ring')}
      onPointerEnter={() => { if (remote) prefetchPostFile(qc, fileRef, { bytes: true }); }}
      onFocus={() => { if (remote) prefetchPostFile(qc, fileRef, { bytes: true }); }}
      onClick={(e) => {
        e.stopPropagation();
        if (openInPanel && post) {
          openInPanel(post, file);
          return;
        }
        if (busy) return;
        const going = openPostFile(qc, fileRef);
        setBusy(true);
        going.catch(() => toast({ variant: 'destructive', title: t('bots:postFiles.openFailed', { name: file.name }) }))
          .finally(() => setBusy(false));
      }}
      data-testid="post-file"
    >
      {body}
    </button>
  );
}
