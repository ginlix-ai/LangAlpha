import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';
import { FileUp } from 'lucide-react';
import { apiErrorReason, apiErrorStatus } from '@/api/errors';
import {
  secretImportRefusal,
  type SecretImportPreview,
  type SecretImportResult,
  type SecretImportSkipped,
} from '@/api/vaultImport';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { toast } from '@/components/ui/use-toast';
import { useImportUserVaultSecrets, usePreviewUserVaultImport } from '@/hooks/useUserVault';
import { useLocale } from '@/hooks/useLocale';
import { formatList } from '@/lib/format';
import { MAX_SECRET_IMPORT_BYTES } from '@/pages/ChatAgent/utils/api/userVault';
import { markJustAdded } from '../../hooks/useJustAdded';
import { SecretImportList, SkippedLine } from './SecretImportList';

/** A refusal said in the dialog, with the lines the server left out when it names them. */
interface Refusal {
  message: string;
  skipped: readonly SecretImportSkipped[];
}

function refusal(t: TFunction, err: unknown): Refusal {
  const coded = secretImportRefusal(err);
  if (coded?.code === 'secret_limit') {
    // The server's message is written for the agent; the user reads the app's.
    const room = Math.max(0, coded.remaining_slots);
    return { message: room > 0 ? t('vault:import.noRoom', { count: room }) : t('vault:import.noRoomAtAll'), skipped: [] };
  }
  if (coded?.code === 'nothing_to_import') return { message: t('vault:import.nothingFound'), skipped: coded.skipped };
  if (apiErrorStatus(err) === 422) return { message: t('vault:import.invalid'), skipped: [] };
  const reason = apiErrorReason(err, t);
  return { message: reason ? t('vault:import.failed', { reason }) : t('vault:import.failedRetry'), skipped: [] };
}

const byteLength = (text: string) => new TextEncoder().encode(text).byteLength;

/** Where the text came from: a file by its name, or the paste box. */
type Source = { kind: 'file'; name: string } | { kind: 'paste' };

type PreviewStepState = {
  kind: 'preview';
  /** The text the preview read, which the import sends again. */
  text: string;
  source: Source;
  preview: SecretImportPreview;
  unchecked: ReadonlySet<string>;
  refusal?: Refusal;
  /** Chosen names the preview listed as new, saved elsewhere before the import went. */
  takenMeanwhile?: readonly string[];
};

type Step = { kind: 'input'; refusal?: Refusal } | PreviewStepState;

/**
 * Imports a `.env` file into the vault: the user picks a file or pastes its
 * text, sees the names it holds (those that would replace a saved value first,
 * never a value), unchecks any to leave out, and imports. The text lives in
 * this dialog's state alone, never a query key, a cache or a log, and the
 * parent mounts it only while open, so closing drops it. A picked file's text
 * goes straight to the preview and never into the paste box.
 *
 * The import replaces only the saved keys its preview showed: a key saved
 * elsewhere after the preview is refused, and the dialog reads the text again
 * so the user sees it listed as a replacement before importing.
 */
export function ImportEnvDialog({
  onImported,
  onClose,
}: {
  /** What was written, before the dialog closes. */
  onImported: (result: SecretImportResult) => void;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  // What the user typed, and only that.
  const [paste, setPaste] = useState('');
  const [step, setStep] = useState<Step>({ kind: 'input' });
  const preview = usePreviewUserVaultImport();
  const importing = useImportUserVaultSecrets();
  // An import can finish after this dialog was closed and another opened, and
  // closing is the page's: only the dialog that is still open closes itself.
  const open = useRef(true);
  useEffect(() => {
    open.current = true;
    return () => {
      open.current = false;
    };
  }, []);
  // A picked file is read before its preview is asked for; text pasted
  // meanwhile must not be previewed and then replaced by the file's.
  const [reading, setReading] = useState(false);
  const busy = reading || preview.isPending || importing.isPending;
  const tooLarge: Refusal = { message: t('vault:import.tooLarge'), skipped: [] };

  function read(text: string, source: Source) {
    if (byteLength(text) > MAX_SECRET_IMPORT_BYTES) {
      setStep({ kind: 'input', refusal: tooLarge });
      return;
    }
    setStep({ kind: 'input' });
    void preview.mutateAsync(text).then(
      (found) => setStep({ kind: 'preview', text, source, preview: found, unchecked: new Set() }),
      (err: unknown) => setStep({ kind: 'input', refusal: refusal(t, err) }),
    );
  }

  function pick(file: File) {
    if (file.size > MAX_SECRET_IMPORT_BYTES) {
      setStep({ kind: 'input', refusal: tooLarge });
      return;
    }
    setReading(true);
    void file.text().then(
      (text) => {
        setReading(false);
        // The file takes the place of what was typed, so going back leaves an empty box.
        setPaste('');
        read(text, { kind: 'file', name: file.name });
      },
      () => {
        setReading(false);
        setStep({ kind: 'input', refusal: { message: t('vault:import.invalid'), skipped: [] } });
      },
    );
  }

  function submit(from: PreviewStepState) {
    setStep({ ...from, refusal: undefined });
    // The ticked names, not the unticked: a file far larger than the vault
    // leaves more unticked than a request may name, while what fits is small.
    const chosen = from.preview.secrets.filter((s) => !from.unchecked.has(s.name));
    const only = chosen.map((s) => s.name);
    const replacing = chosen.filter((s) => s.exists).map((s) => s.name);
    void importing.mutateAsync({ content: from.text, only, replacing }).then(
      (result) => {
        for (const name of result.created) markJustAdded('secret', name);
        toast({ description: t('vault:import.done', { count: result.created.length + result.replaced.length }) });
        onImported(result);
        if (open.current) onClose();
      },
      (err: unknown) => {
        if (secretImportRefusal(err)?.code === 'secret_taken') reread(from);
        else setStep({ ...from, refusal: refusal(t, err) });
      },
    );
  }

  /** The same text previewed again after keys were saved elsewhere, keeping what the user unticked. */
  function reread(from: PreviewStepState) {
    void preview.mutateAsync(from.text).then(
      (found) => {
        const held = new Set(from.preview.secrets.filter((s) => s.exists).map((s) => s.name));
        const listed = new Set(found.secrets.map((s) => s.name));
        const unchecked = new Set([...from.unchecked].filter((name) => listed.has(name)));
        const takenMeanwhile = found.secrets
          .filter((s) => s.exists && !held.has(s.name) && !unchecked.has(s.name))
          .map((s) => s.name);
        setStep({ ...from, preview: found, unchecked, refusal: undefined, takenMeanwhile });
      },
      (err: unknown) => setStep({ ...from, refusal: refusal(t, err) }),
    );
  }

  return (
    <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
      <DialogContent
        data-testid="import-env-dialog"
        className="border sm:max-w-md"
        style={{
          backgroundColor: 'var(--color-shell-float, var(--color-bg-elevated))',
          borderColor: 'var(--color-shell-edge, var(--color-border-elevated))',
        }}
      >
        {step.kind === 'input' ? (
          <InputStep
            paste={paste}
            busy={busy}
            refusal={step.refusal}
            onPaste={(text) => {
              setPaste(text);
              if (step.refusal) setStep({ kind: 'input' });
            }}
            onPick={pick}
            onContinue={() => read(paste, { kind: 'paste' })}
            onCancel={onClose}
          />
        ) : (
          <PreviewStep
            step={step}
            busy={busy}
            onToggle={(unchecked) => setStep({ ...step, unchecked, refusal: undefined })}
            onBack={() => setStep({ kind: 'input' })}
            onSubmit={() => submit(step)}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

/** What both steps share: the question, the step's body, a refusal when there is one, and the buttons. */
function StepLayout({
  title,
  lead,
  refusal,
  actions,
  children,
}: {
  title: string;
  lead: string;
  refusal: Refusal | undefined;
  actions: ReactNode;
  children: ReactNode;
}) {
  return (
    <>
      <DialogHeader className="text-left sm:text-left">
        <DialogTitle className="title-font text-base" style={{ color: 'var(--color-text-primary)' }}>
          {title}
        </DialogTitle>
        <DialogDescription className="break-words" style={{ color: 'var(--color-text-secondary)' }}>
          {lead}
        </DialogDescription>
      </DialogHeader>
      {children}
      {refusal && (
        <div role="alert" className="grid gap-1">
          <p className="text-sm" style={{ color: 'var(--color-loss)' }}>
            {refusal.message}
          </p>
          <SkippedLine skipped={refusal.skipped} />
        </div>
      )}
      <DialogFooter className="gap-2 sm:gap-0">{actions}</DialogFooter>
    </>
  );
}

function InputStep({
  paste,
  busy,
  refusal,
  onPaste,
  onPick,
  onContinue,
  onCancel,
}: {
  paste: string;
  busy: boolean;
  refusal: Refusal | undefined;
  onPaste: (text: string) => void;
  onPick: (file: File) => void;
  onContinue: () => void;
  onCancel: () => void;
}) {
  const { t } = useTranslation();
  const pasteId = useId();
  const fileRef = useRef<HTMLInputElement>(null);

  return (
    <StepLayout
      title={t('vault:import.title')}
      lead={t('vault:import.lead')}
      refusal={refusal}
      actions={
        <>
          <Button type="button" variant="ghost" onClick={onCancel} style={{ color: 'var(--color-text-primary)' }}>
            {t('common.cancel')}
          </Button>
          <Button type="button" disabled={busy || paste.trim() === ''} onClick={onContinue}>
            {t('vault:import.continue')}
          </Button>
        </>
      }
    >
      <div className="grid gap-3">
        <div>
          <input
            ref={fileRef}
            type="file"
            className="hidden"
            data-testid="import-env-file"
            onChange={(e) => {
              const file = e.target.files?.[0];
              // Cleared, so the same file can be picked again and the input holds nothing.
              e.target.value = '';
              if (file) onPick(file);
            }}
          />
          <Button type="button" variant="outline" size="sm" className="gap-1.5" disabled={busy} onClick={() => fileRef.current?.click()}>
            <FileUp className="h-3.5 w-3.5" aria-hidden />
            {t('vault:import.chooseFile')}
          </Button>
        </div>
        <div className="grid gap-1.5">
          <label htmlFor={pasteId} className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('vault:import.pasteLabel')}
          </label>
          <textarea
            id={pasteId}
            value={paste}
            onChange={(e) => onPaste(e.target.value)}
            disabled={busy}
            rows={8}
            spellCheck={false}
            autoComplete="off"
            autoCapitalize="off"
            autoCorrect="off"
            data-1p-ignore
            data-lpignore="true"
            placeholder={t('vault:import.pastePlaceholder')}
            className="w-full resize-y rounded-md bg-transparent px-3 py-2 font-mono text-xs"
            style={{ color: 'var(--color-text-primary)', border: '1px solid var(--color-border-muted)' }}
          />
        </div>
      </div>
    </StepLayout>
  );
}

function PreviewStep({
  step,
  busy,
  onToggle,
  onBack,
  onSubmit,
}: {
  step: PreviewStepState;
  busy: boolean;
  onToggle: (unchecked: ReadonlySet<string>) => void;
  onBack: () => void;
  onSubmit: () => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { preview: found, unchecked, source, takenMeanwhile = [] } = step;
  const chosen = found.secrets.filter((s) => !unchecked.has(s.name));
  const newChosen = chosen.filter((s) => !s.exists).length;
  const room = Math.max(0, found.remaining_slots);
  const overCap = newChosen > room;

  return (
    <StepLayout
      title={t('vault:import.previewTitle', { count: chosen.length })}
      lead={source.kind === 'file' ? t('vault:import.fromFile', { file: source.name }) : t('vault:import.fromPaste')}
      refusal={step.refusal}
      actions={
        <>
          <Button type="button" variant="ghost" disabled={busy} onClick={onBack} style={{ color: 'var(--color-text-primary)' }}>
            {t('vault:import.back')}
          </Button>
          <Button type="button" disabled={busy || chosen.length === 0 || overCap} onClick={onSubmit}>
            {t('vault:import.submit', { count: chosen.length })}
          </Button>
        </>
      }
    >
      <div className="grid gap-3">
        <SecretImportList
          secrets={found.secrets}
          skipped={found.skipped}
          selection={{
            selected: new Set(chosen.map((s) => s.name)),
            disabled: busy,
            onToggle: (name, on) => {
              const next = new Set(unchecked);
              if (on) next.delete(name);
              else next.add(name);
              onToggle(next);
            },
          }}
        />
        {takenMeanwhile.length > 0 && (
          <p data-testid="import-env-taken" role="status" className="text-sm" style={{ color: 'var(--color-warning)' }}>
            {t('vault:import.takenMeanwhile', { count: takenMeanwhile.length, names: formatList(takenMeanwhile, locale) })}
          </p>
        )}
        {overCap && (
          <p data-testid="import-env-no-room" className="text-sm" style={{ color: 'var(--color-warning)' }}>
            {room > 0 ? t('vault:import.noRoom', { count: room }) : t('vault:import.noRoomAtAll')}
          </p>
        )}
      </div>
    </StepLayout>
  );
}
