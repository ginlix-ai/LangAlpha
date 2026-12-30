import { useState } from 'react';
import { llmProviderArt, nameBesideHost, nameBesideMark } from '@/lib/providerArt';
import { cn } from '@/lib/utils';

/**
 * A model's maker, as the mark beside its name. Nothing for a provider we
 * ship no art for (a user's own endpoint), and nothing when the file fails to
 * load: at text size a stand-in monogram reads as noise, not as a brand.
 */
export function ModelMark({ provider, className }: { provider: string | undefined; className?: string }) {
  const art = provider ? llmProviderArt(provider) : undefined;
  // Keyed by src, so other art re-arms the load rather than inheriting a failure.
  const [failedSrc, setFailedSrc] = useState<string | null>(null);
  if (!art || failedSrc === art.src) return null;
  return (
    <img
      src={art.src}
      alt=""
      aria-hidden
      className={cn(
        'h-3.5 w-3.5 flex-none object-contain',
        // A black mark would vanish on the dark theme, so it is turned light
        // there; the half turn of hue keeps an accent near its own color.
        art.ink && 'invert hue-rotate-180 [[data-theme=light]_&]:filter-none',
        className,
      )}
      onError={() => setFailedSrc(art.src)}
    />
  );
}

/**
 * A model's mark and its name. `short` drops the brand word the mark stands
 * for, where room is tight (the composer's pill); a screen reader, which skips
 * the mark, still hears it. A list keeps full names, which is where models of
 * one maker are told apart, less a host the mark names: at the end of a long
 * name it would cut off what tells two of that host's models apart.
 */
export function MarkedModelName({ provider, name, nameClassName, short = false, wholeOnHover = false }: {
  provider: string | undefined;
  name: string;
  nameClassName?: string;
  short?: boolean;
  /** A name cut short (a custom model's long id) shows whole on hover. */
  wholeOnHover?: boolean;
}) {
  const { shown: hosted, host } = nameBesideHost(name, provider);
  const { shown, brand } = short ? nameBesideMark(name, provider) : { shown: hosted, brand: undefined };
  return (
    <>
      <ModelMark provider={provider} />
      <span
        className={nameClassName}
        // Read on the way in, since the room the name has changes with the
        // picker's layout; a name that fits gets no tooltip repeating it.
        onPointerEnter={wholeOnHover
          ? (e) => { const el = e.currentTarget; el.title = el.scrollWidth > el.clientWidth ? name : ''; }
          : undefined}
      >
        {brand && <span className="sr-only">{brand} </span>}
        {shown}
        {host && <span className="sr-only">{host}</span>}
      </span>
    </>
  );
}
