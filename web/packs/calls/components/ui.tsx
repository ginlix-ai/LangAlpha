import { useId, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { ChevronRight, type LucideIcon } from 'lucide-react';
import { Disclosure } from '@/components/ui/Disclosure';
import { InfoHint } from '@/components/ui/info-hint';
import { Loader } from '@/components/ui/loader';
import { TextShimmer } from '@/components/ui/text-shimmer';
import { Select } from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import { cn } from '@/lib/utils';
import type { Language } from '../api';
import { LANGUAGES } from './constants';

/** A tool's form: a bordered card with its icon and name, centred in the page. */
export function ToolCard({
  icon: Icon,
  title,
  children,
  footer,
  className,
}: {
  icon: LucideIcon;
  title: string;
  children: ReactNode;
  footer?: ReactNode;
  className?: string;
}) {
  return (
    <section
      className={cn('mx-auto w-full max-w-[760px] rounded-xl border p-6 sm:p-8', className)}
      style={{ borderColor: 'var(--color-border-muted)', backgroundColor: 'var(--color-bg-card)' }}
    >
      <header className="mb-6 flex items-center gap-3">
        <Icon aria-hidden="true" className="h-5 w-5" style={{ color: 'var(--color-text-secondary)' }} />
        <h2 className="title-font text-lg font-semibold" style={{ color: 'var(--color-text-primary)' }}>
          {title}
        </h2>
      </header>
      <div className="flex flex-col gap-5">{children}</div>
      {footer ? <footer className="mt-7 flex flex-wrap items-center justify-end gap-3">{footer}</footer> : null}
    </section>
  );
}

/** A field's name, with its mark: required, optional, or an explanation. */
export function FieldLabel({
  htmlFor,
  children,
  required,
  optional,
  hint,
}: {
  htmlFor?: string;
  children: ReactNode;
  required?: boolean;
  optional?: boolean;
  hint?: { id: string; text: string; name: string };
}) {
  const { t } = useTranslation();
  return (
    <div className="mb-2 flex items-center justify-between gap-2">
      <div className="flex items-center gap-1.5">
        <label htmlFor={htmlFor} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {children}
          {required ? (
            <span aria-hidden="true" className="ml-0.5" style={{ color: 'var(--color-accent-primary)' }}>
              *
            </span>
          ) : null}
        </label>
        {hint ? (
          <InfoHint name={hint.name} id={hint.id}>
            {hint.text}
          </InfoHint>
        ) : null}
      </div>
      {optional ? (
        <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('calls:common.optional')}
        </span>
      ) : null}
    </div>
  );
}

export function LanguageField({ value, onChange }: { value: Language; onChange: (value: Language) => void }) {
  const { t } = useTranslation();
  const id = useId();
  return (
    <div>
      <FieldLabel
        htmlFor={id}
        hint={{ id: `${id}-hint`, name: t('calls:common.language'), text: t('calls:common.languageHint') }}
      >
        {t('calls:common.language')}
      </FieldLabel>
      <Select
        id={id}
        value={value}
        aria-describedby={`${id}-hint`}
        onChange={(event) => onChange(event.target.value as Language)}
        className="w-full"
        style={{ height: 40 }}
      >
        {LANGUAGES.map((code) => (
          <option key={code} value={code}>
            {t(`calls:languages.${code}`)}
          </option>
        ))}
      </Select>
    </div>
  );
}

/** "Custom Guide": shut until asked for, since most calls need none. */
export function GuideField({ value, onChange }: { value: string; onChange: (value: string) => void }) {
  const { t } = useTranslation();
  const id = useId();
  const [open, setOpen] = useState(value.trim() !== '');
  return (
    <div>
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-1.5">
          <button
            type="button"
            aria-expanded={open}
            aria-controls={id}
            onClick={() => setOpen((v) => !v)}
            className="tap-target flex items-center gap-1.5 text-sm font-medium"
            style={{ color: 'var(--color-text-primary)' }}
          >
            <ChevronRight
              aria-hidden="true"
              className={cn('h-4 w-4 transition-transform', open && 'rotate-90')}
              style={{ color: 'var(--color-text-tertiary)' }}
            />
            {t('calls:common.customGuide')}
          </button>
          <InfoHint name={t('calls:common.customGuide')} id={`${id}-hint`}>
            {t('calls:common.customGuideHint')}
          </InfoHint>
        </div>
        <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('calls:common.optional')}
        </span>
      </div>
      <Disclosure open={open} id={id} className="pt-2">
        <Textarea
          value={value}
          onChange={(event) => onChange(event.target.value)}
          placeholder={t('calls:common.customGuidePlaceholder')}
          aria-describedby={`${id}-hint`}
          aria-label={t('calls:common.customGuide')}
          rows={4}
          maxLength={4000}
        />
      </Disclosure>
    </div>
  );
}

/**
 * A note above a form's buttons. `warning` is a thing to check before
 * committing; `neutral` is a plain fact about the server (no bot joins here).
 * Neither is blue: blue is the comment layer's alone (DESIGN.md).
 */
export function Notice({ children, tone = 'warning' }: { children: ReactNode; tone?: 'warning' | 'neutral' }) {
  return (
    <div
      role="note"
      className="rounded-lg px-4 py-3 text-sm leading-6"
      style={
        tone === 'warning'
          ? { backgroundColor: 'var(--color-warning-soft)', color: 'var(--color-warning)' }
          : {
              border: '1px solid var(--color-border-muted)',
              color: 'var(--color-text-secondary)',
            }
      }
    >
      {children}
    </div>
  );
}

/** Live work: the ascii glyph beside a shimmering label (DESIGN.md § Status & liveness). */
export function Working({ label }: { label: string }) {
  return (
    <div role="status" className="flex items-center gap-2 text-sm">
      <Loader size={14} label={label} />
      <TextShimmer as="span">{label}</TextShimmer>
    </div>
  );
}

/** Nothing here yet: the dot-grid is for empty states alone (DESIGN.md). */
export function Empty({ children }: { children: ReactNode }) {
  return (
    <div
      className="dot-grid rounded-xl border px-6 py-12 text-center text-sm"
      style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}
    >
      {children}
    </div>
  );
}


export function ErrorText({ children }: { children: ReactNode }) {
  return (
    <p role="alert" className="text-sm" style={{ color: 'var(--color-loss)' }}>
      {children}
    </p>
  );
}
