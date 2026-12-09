import { BRAND_NAME } from '@/config/brand';
import React from 'react';
import { useTranslation } from 'react-i18next';
import shellParts from 'virtual:packs/shell';
import './PageLoading.css';

/**
 * Rows must outsize any viewport (the component clips the excess): 120 rows
 * of ~560ch cover 4K in both axes at the 12px wall type size. The words are
 * the packs' (`loadingWall`); with none there is no wall to draw.
 */
function buildWall(tokens: readonly string[]): string {
  if (!tokens.length) return '';
  const rows: string[] = [];
  for (let r = 0; r < 120; r++) {
    const shift = (r * 7) % tokens.length;
    const rotated = tokens.slice(shift).concat(tokens.slice(0, shift));
    rows.push(rotated.concat(rotated, rotated).join('   ').slice(0, 560));
  }
  return rows.join('\n');
}

const WALL = buildWall(shellParts.flatMap(({ part }) => part.loadingWall ?? []));

/**
 * The readout ahead of the label spells the product name in ASCII, a byte at
 * a time. A byte holds for `dwell` ticks, then walks to the next one bit per
 * tick, low bit first, so the bits change like a Gray code and never jump.
 * It leads the label the way every other liveness glyph in the app leads its
 * text.
 */
function buildByteWalk(word: string, dwell: number): string[] {
  const bits = (byte: number) => byte.toString(2).padStart(8, '0');
  const codes = [...word].map((ch) => ch.charCodeAt(0));
  const frames: string[] = [];
  codes.forEach((code, i) => {
    for (let t = 0; t < dwell; t++) frames.push(bits(code));
    const next = codes[(i + 1) % codes.length];
    let byte = code;
    for (let bit = 0; bit < 8; bit++) {
      if (((byte ^ next) >> bit) & 1) {
        byte ^= 1 << bit;
        // The landing frame is the next letter's first dwell frame.
        if (byte !== next) frames.push(bits(byte));
      }
    }
  });
  return frames;
}

const BYTE_WALK = buildByteWalk(BRAND_NAME, 6);
const BYTE_WALK_STYLE = { '--pl-frames': String(BYTE_WALK.length) } as React.CSSProperties;

interface PageLoadingProps {
  /**
   * `screen` (default) fills the viewport on the page background — for the
   * auth gates and top-level route Suspense. `pane` fills its parent with a
   * transparent background — for Suspense fallbacks inside the app shell,
   * where the layout already paints the background.
   */
  variant?: 'screen' | 'pane';
}

/**
 * Branded loading state: the research terminal warming up. A dim full-bleed
 * wall of a pack's words with an ember scan band sweeping through it, the
 * login tape idiom at room scale, in pure CSS so it stays in the main bundle
 * and mounts instantly while route chunks load.
 */
function PageLoading({ variant = 'screen' }: PageLoadingProps) {
  const { t } = useTranslation();
  return (
    <div
      className={`page-loading${variant === 'pane' ? ' page-loading--pane' : ''}`}
      role="status"
    >
      {WALL && (
        <>
          <div className="page-loading__wall" aria-hidden="true">
            {WALL}
          </div>
          <div className="page-loading__scan" aria-hidden="true">
            <div className="page-loading__scan-inner">{WALL}</div>
          </div>
        </>
      )}
      <div className="page-loading__center">
        <p className="page-loading__label">
          <span className="page-loading__bytes" aria-hidden="true">
            <span className="page-loading__bytes-strip" style={BYTE_WALK_STYLE}>
              {BYTE_WALK.map((bits, i) => (
                <span key={i}>{bits}</span>
              ))}
            </span>
          </span>
          {t('common.loading')}
        </p>
      </div>
    </div>
  );
}

export default PageLoading;
