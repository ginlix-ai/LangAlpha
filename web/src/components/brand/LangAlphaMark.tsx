import type { SVGProps } from 'react';
import { inlineMark, logoMark } from '@/config/brandAssets';

/**
 * Our own mark, drawn rather than fetched.
 *
 * Inline and stroked in `currentColor` so it takes the tint of whatever tile
 * it sits in: the same mark reads on a light bed and a dark one without a
 * second asset, and it cannot drift from the theme the way a pair of
 * theme-picked files does. The favicons keep their own opaque beds because a
 * browser tab has no surface to inherit; a tile in a list does.
 */
export function LangAlphaMark({ className = '' }: { className?: string }) {
  return <MarkSvg fill="none" stroke="currentColor" strokeWidth={3} aria-hidden className={className} />;
}

/**
 * The mark in an `<svg>` the caller sizes and strokes, for a surface that draws
 * it apart from a tile. Every inline mark is drawn here, so its outline is
 * read in one chunk rather than split into one of its own.
 */
export function MarkSvg({ strokes, ...svg }: SVGProps<SVGSVGElement> & { strokes?: SVGProps<SVGPathElement> }) {
  return (
    <svg viewBox={inlineMark.viewBox} {...svg}>
      {inlineMark.paths.map((path) => (
        <path key={path.d} d={path.d} {...strokes} strokeLinecap={path.linecap} />
      ))}
    </svg>
  );
}

/**
 * The mark in the logo's own box, a little smaller in it than in the
 * favicon's, for the loading mark and the sign-in page. `strokes` styles each
 * path by its place, since the loading mark draws them one after another.
 */
export function LogoMarkSvg({ strokes, ...svg }: SVGProps<SVGSVGElement> & { strokes?: (index: number) => SVGProps<SVGPathElement> }) {
  return (
    <svg viewBox={logoMark.viewBox} {...svg}>
      {logoMark.paths.map((path, index) => (
        <path key={path.d} d={path.d} {...strokes?.(index)} strokeLinecap={path.linecap} />
      ))}
    </svg>
  );
}
