/**
 * Creating a bot, in two steps: the person says what it should do (or that
 * they are not sure yet, and the bot works it out as they talk), then picks
 * one of the names suggested from that (or types their own) and creates it.
 * Everything else starts at a default, shown as a short summary that
 * Customize opens into a form; the bot's settings change all of it later but
 * where it works.
 */
import { useId, useRef, useState, type FormEvent } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { useCreateBot } from '@/hooks/useBots';
import { useIsMobile } from '@/hooks/useIsMobile';
import { ComposerPopoverHost } from '@/components/ui/chat-input.composerPopover';
import { botRefusal } from '@/api/botRefusal';
import { apiErrorReason } from '@/api/errors';
import { cn } from '@/lib/utils';
import { BOT_NAME_MAX, isValidBotHandle } from '@/lib/bots';
import type { Bot } from '@/types/bots';
import { useComputersPanel } from '../../hooks/computerPanelStore';
import { botChatPath } from '../../utils/chatRoutes';
import { HandleInput, HandleNote } from './botFields';
import { DescribeStep } from './createBot/DescribeStep';
import { DEFAULT_BOT_SETUP, botCreateBody, type BotSetup } from './createBot/draft';
import { DIALOG_FILL, FIELD_LABEL, StickyFooter } from './createBot/layout';
import { NamePicks } from './createBot/NamePicks';
import { SetupPickers } from './createBot/SetupPickers';
import { StartOptions } from './createBot/StartOptions';
import { useNameHandle } from './createBot/useNameHandle';
import { useNameSuggestions } from './createBot/useNameSuggestions';

interface CreateBotDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** After the bot is made and its conversation opened. */
  onCreated?: (bot: Bot) => void;
}

export default function CreateBotDialog(props: CreateBotDialogProps) {
  // Each opening starts a fresh session; the last one stays drawn while it
  // closes.
  const [session, setSession] = useState(0);
  const [wasOpen, setWasOpen] = useState(props.open);
  if (props.open !== wasOpen) {
    setWasOpen(props.open);
    if (props.open) setSession((n) => n + 1);
  }
  return <CreateBotSession key={session} {...props} />;
}

/** One opening of the dialog and its form, whose own requests say when it
 *  may not close. */
function CreateBotSession({ open, onOpenChange, onCreated }: CreateBotDialogProps) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const create = useCreateBot();
  // Creating a workspace may send the person to Computers. Release this
  // dialog's focus trap until they return, keeping the bot draft here.
  const { panel: computersPanel, specComputerId } = useComputersPanel();
  const ids = { name: useId(), handle: useId(), handleNote: useId() };
  const handleRef = useRef<HTMLInputElement>(null);

  const [step, setStep] = useState<'describe' | 'name'>('describe');
  const [description, setDescription] = useState('');
  // Left step one by "Not sure yet": no description, the bot writes its own.
  const [learns, setLearns] = useState(false);
  const trimmedDescription = description.trim();
  const described = learns ? null : trimmedDescription || null;
  const names = useNameSuggestions(described);
  const field = useNameHandle(names.state.seen);
  const [setup, setSetup] = useState<BotSetup>(DEFAULT_BOT_SETUP);
  const changeSetup = (patch: Partial<BotSetup>) => setSetup((prev) => ({ ...prev, ...patch }));
  const [customizing, setCustomizing] = useState(false);
  // The server's refusal of the model or effort, said at that control.
  const [modelError, setModelError] = useState<string | null>(null);
  const [formError, setFormError] = useState<string | null>(null);

  const trimmedName = field.name.trim();
  const canCreate = !!trimmedName && isValidBotHandle(field.handle) && !create.isPending;
  // While a request runs the dialog stays open.
  const busy = !!names.state.first || create.isPending;
  const close = () => onOpenChange(false);
  const isMobile = useIsMobile();
  // The model and workspace pickers open inside the dialog, which keeps focus
  // and presses to itself, so they draw in its box (ComposerPopoverHost). On
  // a desktop that box would clip them if it scrolled, so the body scrolls in
  // a box of its own here.
  const [host, setHost] = useState<HTMLDivElement | null>(null);

  const goToNames = async (learn: boolean) => {
    if ((!learn && !trimmedDescription) || names.state.first) return;
    const about = learn ? null : trimmedDescription;
    setLearns(learn);
    // The names on show were made for this: going back and on again without
    // a change keeps them, and what was typed over them.
    if (names.state.madeFor === (about ?? '')) {
      setStep('name');
      return;
    }
    const answer = await names.askFirst(about);
    if (!answer) return;
    changeSetup({ handsTo: answer.workspaceId });
    field.fill(answer.picks[0]);
    setFormError(null);
    setStep('name');
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!canCreate) return;
    setFormError(null);
    field.refuseHandle(null);
    setModelError(null);
    try {
      const bot = await create.mutateAsync(botCreateBody({
        ...setup,
        description: learns ? null : trimmedDescription,
        name: trimmedName,
        handle: field.handle,
      }));
      close();
      onCreated?.(bot);
      navigate(botChatPath(bot), { state: { workspaceId: bot.thread_workspace_id } });
    } catch (err) {
      const refusal = botRefusal(err);
      if (refusal?.field === 'handle') {
        field.refuseHandle(t('bots:create.handleTaken', { handle: field.handle }));
        handleRef.current?.focus();
      } else if (refusal?.field === 'model') {
        setModelError(refusal.message);
      } else {
        setFormError(apiErrorReason(err, t) ?? t('bots:create.failed'));
      }
    }
  };

  const form = step === 'describe' ? (
    <DescribeStep
      description={description}
      onDescription={setDescription}
      asking={names.state.first}
      onContinue={() => void goToNames(false)}
      onNotSure={() => void goToNames(true)}
      onCancel={close}
    />
  ) : (
    <form className="flex flex-col gap-4" onSubmit={(e) => void submit(e)}>
      <div className="flex items-baseline gap-3 text-[0.8125rem] leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>
        {learns ? (
          <p className="min-w-0 flex-1">{t('bots:create.learnsSummary')}</p>
        ) : (
          <p className="line-clamp-2 min-w-0 flex-1" title={trimmedDescription}>{trimmedDescription}</p>
        )}
        <button
          type="button"
          className="shrink-0 rounded-sm underline underline-offset-4"
          style={{ color: 'var(--color-text-primary)' }}
          onClick={() => setStep('describe')}
          disabled={create.isPending}
        >
          {learns ? t('bots:create.writeOne') : t('bots:create.editDescription')}
        </button>
      </div>

      {names.state.shown.length > 0 && (
        <NamePicks names={names} name={trimmedName} handle={field.handle} onPick={field.fill} />
      )}

      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
        <div className="flex min-w-0 flex-col gap-1.5">
          <label htmlFor={ids.name} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:fields.name')}
          </label>
          <Input
            id={ids.name}
            value={field.name}
            maxLength={BOT_NAME_MAX}
            autoFocus={names.state.shown.length === 0}
            placeholder={t('bots:fields.namePlaceholder')}
            onChange={(e) => field.changeName(e.target.value)}
            autoComplete="off"
          />
        </div>
        <div className="flex min-w-0 flex-col gap-1.5">
          <label htmlFor={ids.handle} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:fields.handle')}
          </label>
          <HandleInput
            id={ids.handle}
            inputRef={handleRef}
            value={field.handle}
            error={field.error}
            describedBy={ids.handleNote}
            onChange={field.changeHandle}
            onBlur={field.leaveHandle}
          />
        </div>
      </div>
      <HandleNote id={ids.handleNote} handle={field.handle} error={field.error} />

      <SetupPickers
        disabled={create.isPending}
        livesIn={setup.livesIn}
        model={{ model: setup.model, effort: setup.effort }}
        modelError={modelError}
        onLivesIn={(livesIn) => changeSetup({ livesIn })}
        onModel={(choice) => { changeSetup(choice); setModelError(null); }}
        onLeave={close}
      />

      <StartOptions look={setup} onChange={changeSetup} customizing={customizing} onCustomizing={setCustomizing} />

      {formError && (
        <p role="alert" className="text-[0.8125rem]" style={{ color: 'var(--color-loss)' }}>{formError}</p>
      )}

      <StickyFooter>
        <Button type="button" variant="ghost" onClick={() => setStep('describe')} disabled={create.isPending}>
          {t('common.back')}
        </Button>
        <Button type="submit" disabled={!canCreate} aria-busy={create.isPending}>
          {create.isPending ? t('bots:create.creating') : t('bots:create.submit')}
        </Button>
      </StickyFooter>
    </form>
  );

  const body = (
    <>
      <DialogHeader>
        <DialogTitle className="title-font">{t('bots:create.title')}</DialogTitle>
        <DialogDescription className="sr-only">{t('bots:create.description')}</DialogDescription>
      </DialogHeader>
      {form}
    </>
  );
  return (
    <Dialog open={open && !computersPanel && !specComputerId} onOpenChange={(next) => { if (!busy) onOpenChange(next); }}>
      <DialogContent
        ref={setHost}
        closeDisabled={busy}
        className={cn('sm:max-w-lg', !isMobile && 'overflow-visible p-0')}
        style={{ backgroundColor: DIALOG_FILL, borderColor: 'var(--color-shell-edge, var(--color-border-muted))' }}
        // Escape in an open picker, or in the note on names, closes that, not
        // the dialog.
        onEscapeKeyDown={(e) => {
          if (e.target instanceof Element && e.target.closest('[data-composer-panel], [data-name-note]')) e.preventDefault();
        }}
      >
        <ComposerPopoverHost value={host}>
          {isMobile ? body : (
            <div className="grid max-h-[85vh] gap-4 overflow-y-auto rounded-[inherit] p-6 *:min-w-0">{body}</div>
          )}
        </ComposerPopoverHost>
      </DialogContent>
    </Dialog>
  );
}
