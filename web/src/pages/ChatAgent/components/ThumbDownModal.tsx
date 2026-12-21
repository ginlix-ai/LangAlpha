import React, { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Info } from 'lucide-react';
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogDescription,
  DialogFooter,
} from '@/components/ui/dialog';
import { issueCategoriesFor } from './thumbDownCategories';
import { useReportsState } from '@/hooks/useReportsEnabled';
import { useServerPacks } from '@/hooks/useServerPacks';


interface ThumbDownModalProps {
  isOpen: boolean;
  /** False where the review is not the viewer's to ask for (another
   *  member's turn in a shared thread): the consent is not offered. */
  humanReview?: boolean;
  onSubmit: (issueCategories: string[], comment: string | null, consentHumanReview: boolean) => void;
  onCancel: () => void;
}

/**
 * ThumbDownModal Component
 *
 * Feedback modal for reporting issues with assistant responses.
 * Allows selecting issue categories, adding comments, and
 * optionally consenting to anonymous human review for credit refund.
 */
function ThumbDownModal({ isOpen, humanReview = true, onSubmit, onCancel }: ThumbDownModalProps): React.ReactElement {
  const { t } = useTranslation();
  // The server sends a thumbs-down to the team whenever it takes reports, so
  // the dialog says so unless this deployment is known not to. A review is
  // offered only where it is known to reach someone.
  const reports = useReportsState();
  const categories = issueCategoriesFor(useServerPacks());
  const [selectedCategories, setSelectedCategories] = useState<Set<string>>(new Set());
  const [comment, setComment] = useState('');
  const [consentHumanReview, setConsentHumanReview] = useState(false);

  const commentId = useId();
  const reviewBodyId = useId();

  const toggleCategory = (cat: string): void => {
    setSelectedCategories(prev => {
      const next = new Set(prev);
      if (next.has(cat)) next.delete(cat);
      else next.add(cat);
      return next;
    });
  };

  const handleSubmit = (): void => {
    if (selectedCategories.size === 0) return;
    onSubmit(
      Array.from(selectedCategories),
      comment.trim() || null,
      reports === true && humanReview && consentHumanReview,
    );
  };

  return (
    <Dialog open={isOpen} onOpenChange={(open) => { if (!open) onCancel(); }}>
      <DialogContent
        // The shadow is a class, not inline, so the card styles can lay the
        // dialog flat (styles/cardStyle.css).
        className="shadow-[0_20px_60px_rgba(0,0,0,0.5),0_0_0_1px_rgba(255,255,255,0.06)] [&>button:last-child]:hidden"
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-elevated))',
          borderColor: 'var(--color-shell-edge, var(--color-border-default))',
        }}
      >
        <DialogHeader>
          <DialogTitle className="text-base" style={{ color: 'var(--color-text-primary)' }}>
            {t('chatView:report.thumbs.title')}
          </DialogTitle>
          <DialogDescription className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t(reports === false ? 'chatView:report.thumbs.descriptionLocal' : humanReview ? 'chatView:report.thumbs.description' : 'chatView:report.thumbs.descriptionNoReview')}
          </DialogDescription>
        </DialogHeader>

        {/* Issue categories */}
        <p className="text-sm font-medium mb-1" style={{ color: 'var(--color-text-secondary)' }}>
          {t('chatView:report.thumbs.whatWentWrong')}
        </p>
        <div className="flex flex-wrap gap-2 mb-2">
          {categories.map(({ value: cat, key }) => {
            const selected = selectedCategories.has(cat);
            return (
              <button
                key={cat}
                aria-pressed={selected}
                onClick={() => toggleCategory(cat)}
                className="px-3 py-1.5 rounded-full text-xs font-medium transition-colors"
                style={{
                  backgroundColor: selected ? 'var(--color-graphite-soft)' : 'transparent',
                  color: selected ? 'var(--color-graphite)' : 'var(--color-text-secondary)',
                  border: `1px solid ${selected ? 'var(--color-graphite)' : 'var(--color-border-muted)'}`,
                }}
              >
                {t(`chatView:report.thumbs.categories.${key}`)}
              </button>
            );
          })}
        </div>

        {/* Comment */}
        <label className="block text-sm mb-1" htmlFor={commentId} style={{ color: 'var(--color-text-secondary)' }}>
          {t('chatView:report.thumbs.commentLabel')}
        </label>
        <textarea
          id={commentId}
          value={comment}
          onChange={(e: React.ChangeEvent<HTMLTextAreaElement>) => setComment(e.target.value)}
          maxLength={4000}
          placeholder={t('chatView:report.thumbs.commentPlaceholder')}
          rows={3}
          className="w-full rounded-lg px-3 py-2.5 text-sm resize-none mb-2"
          style={{
            backgroundColor: 'var(--color-bg-page)',
            color: 'var(--color-text-primary)',
            border: '1px solid var(--color-border-muted)',
          }}
        />

        {/* Human review consent, only where a report reaches the team: elsewhere
            nobody would review it. */}
        {reports === true && humanReview && (
          <div
            className="rounded-lg pl-2.5 pr-3 py-2.5 pointer-coarse:pt-0"
            style={{
              backgroundColor: 'var(--color-bg-surface)',
              border: `1px solid ${consentHumanReview ? 'var(--color-border-elevated)' : 'var(--color-border-muted)'}`,
            }}
          >
            <label className="flex w-fit cursor-pointer items-center gap-2.5 text-sm font-medium text-(--color-text-primary) pointer-coarse:min-h-[44px]">
              <input
                type="checkbox"
                checked={consentHumanReview}
                onChange={(event) => setConsentHumanReview(event.currentTarget.checked)}
                aria-describedby={reviewBodyId}
                className="h-4 w-4 shrink-0 cursor-pointer accent-(--color-graphite)"
              />
              {t('chatView:report.thumbs.reviewTitle')}
            </label>
            {/* Touch browsers can redirect a tap near the explanation to the label. */}
            <span id={reviewBodyId} className="text-xs mt-1.5 flex items-start gap-1 text-(--color-text-tertiary) pointer-coarse:mt-[12px]">
              <Info aria-hidden className="h-3 w-3 shrink-0 mt-0.5" />
              {t('chatView:report.thumbs.reviewBody')}
            </span>
          </div>
        )}

        {/* Action buttons */}
        <DialogFooter className="flex-row justify-end gap-3 sm:gap-3">
          <button
            onClick={onCancel}
            className="px-5 py-2 rounded-lg text-sm font-medium transition-colors"
            style={{
              color: 'var(--color-text-secondary)',
              border: '1px solid var(--color-border-muted)',
            }}
          >
            {t('common.cancel')}
          </button>
          <button
            onClick={handleSubmit}
            disabled={selectedCategories.size === 0}
            className="px-5 py-2 rounded-lg text-sm font-medium transition-colors disabled:opacity-30 disabled:cursor-not-allowed bg-(--color-btn-danger) text-white"
          >
            {t('chatView:report.thumbs.submit')}
          </button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

export default ThumbDownModal;
