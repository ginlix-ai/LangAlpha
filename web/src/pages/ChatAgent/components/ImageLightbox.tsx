import { useTranslation } from 'react-i18next';
import { X } from 'lucide-react';
import { Dialog, DialogClose, DialogContent, DialogTitle } from '@/components/ui/dialog';
import { useBackdropDismiss } from '@/hooks/useDialogA11y';
import { cn } from '@/lib/utils';

interface ImageLightboxProps {
  src: string;
  alt?: string;
  fileName?: string;
  open: boolean;
  onClose: () => void;
}

/**
 * An image over the whole window. A dialog, because the image may itself sit in
 * one: Radix stacks the two, so this one is on top, takes the clicks, and
 * closes alone on Escape.
 *
 * A lightbox is a deliberately dark surface, not a dialog scrim: the close
 * button sits on white at 70% and the image is meant to be the only lit thing
 * on screen, so the ground stays black in both themes rather than following
 * the overlay token, which lightens to 45% black under the light palette.
 */
function ImageLightbox({ src, alt, fileName, open, onClose }: ImageLightboxProps) {
  const { t } = useTranslation();
  const backdrop = useBackdropDismiss<HTMLDivElement>(onClose);

  return (
    <Dialog open={open} onOpenChange={(next) => { if (!next) onClose(); }}>
      <DialogContent
        variant="lightbox"
        className={cn(fileName && 'pt-12 pb-4')}
        {...backdrop}
        // Its keys are its own: through the portal they would bubble up the React
        // tree, and the Escape that closes it would act on the panel behind too.
        onKeyDown={(e) => e.stopPropagation()}
      >
        <DialogTitle
          className={fileName ? 'absolute inset-x-16 top-3.5 truncate text-center text-sm leading-5 font-medium tracking-normal text-white/90' : 'sr-only'}
          title={fileName}
          data-bracket={undefined}
        >
          {fileName || alt}
        </DialogTitle>
        <DialogClose
          className={cn('tap-target absolute right-4 z-10 rounded-full p-2 text-white/70 hover:text-white hover:bg-white/10 transition-colors', fileName ? 'top-1' : 'top-4')}
          aria-label={t('common.close')}
        >
          <X className="h-6 w-6" />
        </DialogClose>
        <img
          src={src}
          alt={alt ?? fileName}
          className="max-w-[90vw] max-h-[min(90vh,100%)] object-contain rounded-lg"
          // Not for the backdrop, which checks its own target: the lightbox is a
          // portal, so a click on the image would otherwise bubble up the React
          // tree into the chat message that rendered it.
          onClick={(e) => e.stopPropagation()}
        />
      </DialogContent>
    </Dialog>
  );
}

export default ImageLightbox;
