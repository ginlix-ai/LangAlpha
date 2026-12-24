import type { ComponentProps } from 'react';
import type { ChipFace } from './trayFaces';

/** A face drawn as the chip's button. */
export function FaceButton({ face, ...props }: { face: ChipFace } & ComponentProps<'button'>) {
  return (
    <button type="button" className={face.className} title={face.title} aria-label={face.name} {...props}>
      {face.content}
    </button>
  );
}
