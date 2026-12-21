/**
 * Creating a bot. The person first says what it should do (or that they are
 * not sure yet, and the bot works it out as they talk), then on the name
 * step picks one of the names suggested from that (or types their own) and
 * creates it. Its look and the rest of how it starts (Customize, a short
 * summary until opened) are pages of the name step, each with Cancel and
 * Done, so opening one swaps the dialog's body instead of growing it.
 * Everything starts at a default; the bot's settings change all of it later
 * but where it works.
 *
 * Someone who may make a bot in one of their shared workspaces first picks
 * where it lives: just them, or one of those workspaces, the one the dialog
 * was opened from picked to start with. A workspace bot needs a written
 * description, runs in its workspace for everyone the workspace reaches, and
 * is made through the workspace bots' own route; the create step says what
 * that means.
 */
import { useId, useRef, useState, type FormEvent } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from '@/components/ui/dialog';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { useBotOptions, useCreateBot } from '@/hooks/useBots';
import { useBotWorkspaceChoices, useCreateWorkspaceBot } from '@/hooks/useWorkspaceBots';
import { useIsMobile } from '@/hooks/useIsMobile';
import { ComposerPopoverHost } from '@/components/ui/chat-input.composerPopover';
import { botRefusal } from '@/api/botRefusal';
import { apiErrorObject, apiErrorReason } from '@/api/errors';
import { cn } from '@/lib/utils';
import { BOT_NAME_MAX, isValidBotHandle } from '@/lib/bots';
import type { Bot } from '@/types/bots';
import type { BotWorkspace } from '@/types/workspaceBots';
import type { CharacterLook } from '@/components/botCharacter';
import { useComputersPanel } from '../../hooks/computerPanelStore';
import { botChatPath, workspaceBotSettingsPath } from '../../utils/chatRoutes';
import { HandleInput, HandleNote } from './botFields';
import { DescribeStep } from './createBot/DescribeStep';
import { DEFAULT_BOT_SETUP, botCreateBody, workspaceBotCreateBody, type BotSetup } from './createBot/draft';
import { WorkspacePicker } from './createBot/WorkspacePicker';
import { botPresets, presetSetup, type BotPreset } from './createBot/presets';
import { NewBotLook, NewBotLookPage } from './createBot/NewBotLook';
import { useNewBotLook } from './createBot/lookState';
import { DIALOG_FILL, FIELD_LABEL, StickyFooter } from './createBot/layout';
import { NamePicks } from './createBot/NamePicks';
import { SetupPickers } from './createBot/SetupPickers';
import { CustomizePage, StartOptions } from './createBot/StartOptions';
import { useNameHandle } from './createBot/useNameHandle';
import { useNameSuggestions } from './createBot/useNameSuggestions';

/** Where the dialog is. The look and Customize are pages of the name step,
 *  which keep its fields; each holds what it opened on, which its Cancel (and
 *  Escape) puts back. Back on the name step from one, the button that opened
 *  it takes focus again. */
type Step =
  | { step: 'describe' }
  | { step: 'name'; returnTo?: 'look' | 'customize' }
  /** `opened`: the look the person had made, or null for the name's own. */
  | { step: 'look'; opened: CharacterLook | null }
  | { step: 'customize'; opened: BotSetup };

interface CreateBotDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  /** After the bot is made and its conversation opened. */
  onCreated?: (bot: Bot) => void;
  /** The workspace the create was started from: picked to start with where
   *  the person may make a bot in it. */
  workspaceId?: string | null;
}

/** The refusal of a workspace bot's handle (another of the workspace's bots
 *  has it), apart from its other 409s. */
function sharedHandleTaken(err: unknown): boolean {
  return apiErrorObject(err)?.type === 'handle_taken';
}

/** The refusal of a workspace bot where only the workspace's managers may
 *  make one. */
function makersManagersOnly(err: unknown): boolean {
  return apiErrorObject(err)?.type === 'bot_makers_managers';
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
function CreateBotSession({ open, onOpenChange, onCreated, workspaceId }: CreateBotDialogProps) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const create = useCreateBot();
  const createShared = useCreateWorkspaceBot();
  // The shared workspaces they may make a bot in; none, and the dialog is as
  // it always was. Until the person picks, the one it was opened from is
  // picked, once the list says they may make one there.
  const ownerChoices = useBotWorkspaceChoices();
  const [pickedOwner, setOwner] = useState<BotWorkspace | null | undefined>(undefined);
  const owner = pickedOwner !== undefined ? pickedOwner
    : ownerChoices.find((choice) => choice.workspace_id === workspaceId) ?? null;
  const ownerName = owner?.name ?? '';
  // Creating a workspace may send the person to Computers. Release this
  // dialog's focus trap until they return, keeping the bot draft here.
  const { panel: computersPanel, specComputerId } = useComputersPanel();
  const ids = { name: useId(), handle: useId(), handleNote: useId() };
  const handleRef = useRef<HTMLInputElement>(null);

  const [at, setAt] = useState<Step>({ step: 'describe' });
  const { step } = at;
  const [description, setDescription] = useState('');
  // Left step one by "Not sure yet": no description, the bot writes its own.
  const [learns, setLearns] = useState(false);
  const trimmedDescription = description.trim();
  const described = learns ? null : trimmedDescription || null;
  const names = useNameSuggestions(described);
  const field = useNameHandle(names.state.seen);
  const [setup, setSetup] = useState<BotSetup>(DEFAULT_BOT_SETUP);
  const changeSetup = (patch: Partial<BotSetup>) => setSetup((prev) => ({ ...prev, ...patch }));
  const { data: options, refetch: refetchOptions } = useBotOptions();
  const presets = botPresets(options, t);
  // The preset last picked: it only filled the fields, so the person may
  // have changed any of them since.
  const [preset, setPreset] = useState<BotPreset | null>(null);
  // A preset picked before the options came: its profile and tools are
  // filled once they do, never guessed as the default meanwhile. The wait
  // rides the setup, so a Cancel back to an older setup brings it back too.
  if (setup.presetWaiting && options) {
    setSetup((prev) => (prev.presetWaiting ? { ...prev, ...presetSetup(prev.presetWaiting, options), presetWaiting: null } : prev));
  }
  const look = useNewBotLook(field.name, preset?.accessory);
  // Done keeps what the page shows; Cancel puts back what it opened on.
  const leavePage = (keep: boolean) => {
    if (at.step !== 'look' && at.step !== 'customize') return;
    if (!keep && at.step === 'look') look.change(at.opened);
    if (!keep && at.step === 'customize') setSetup(at.opened);
    setAt({ step: 'name', returnTo: at.step });
  };
  const pickPreset = (next: BotPreset) => {
    const again = preset?.id === next.id;
    // The box takes the starter unless the person wrote their own.
    const untouched = !trimmedDescription || trimmedDescription === preset?.starter.trim();
    if (untouched) setDescription(again ? '' : next.starter);
    changeSetup(again || !options
      ? { profile: null, tone: again ? null : next.tone, tools: null, presetWaiting: again ? null : next }
      : { tone: next.tone, ...presetSetup(next, options), presetWaiting: null });
    setPreset(again ? null : next);
  };
  // The server's refusal of the model or effort, said at that control.
  const [modelError, setModelError] = useState<string | null>(null);
  const [formError, setFormError] = useState<string | null>(null);

  // True from the press of Create, the options request before it included.
  const [preparing, setPreparing] = useState(false);
  const sending = create.isPending || createShared.isPending || preparing;
  const trimmedName = field.name.trim();
  const canCreate = !!trimmedName && isValidBotHandle(field.handle) && !sending;
  // While a request runs the dialog stays open.
  const busy = !!names.state.first || sending;
  const close = () => onOpenChange(false);
  const isMobile = useIsMobile();
  // The model and workspace pickers open inside the dialog, which keeps focus
  // and presses to itself, so they draw in its box (ComposerPopoverHost). On
  // a desktop that box would clip them if it scrolled, so the body scrolls in
  // a box of its own here.
  const [host, setHost] = useState<HTMLDivElement | null>(null);

  const goToNames = async (learn: boolean) => {
    if ((!learn && !trimmedDescription) || names.state.first) return;
    // A workspace bot's description is its editors' to write.
    if (learn && owner) return;
    const about = learn ? null : trimmedDescription;
    setLearns(learn);
    // The names on show were made for this: going back and on again without
    // a change keeps them, and what was typed over them.
    if (names.state.madeFor === (about ?? '')) {
      setAt({ step: 'name' });
      return;
    }
    const answer = await names.askFirst(about);
    if (!answer) return;
    changeSetup({ handsTo: answer.workspaceId });
    field.fill(answer.picks[0]);
    setFormError(null);
    setAt({ step: 'name' });
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!canCreate) return;
    setFormError(null);
    field.refuseHandle(null);
    setModelError(null);
    // Still waiting on the options for a preset: ask once more, and say so
    // where they will not come, so Create is the retry.
    let filled = setup;
    if (setup.presetWaiting) {
      setPreparing(true);
      let got;
      try {
        ({ data: got } = await refetchOptions());
      } finally {
        setPreparing(false);
      }
      if (!got) {
        setFormError(t('bots:create.optionsFailed'));
        return;
      }
      filled = { ...setup, ...presetSetup(setup.presetWaiting, got) };
    }
    const draft = {
      ...filled,
      description: learns ? null : trimmedDescription,
      name: trimmedName,
      handle: field.handle,
      avatar: look.shown,
    };
    try {
      if (owner) {
        // Its maker lands on its settings, where its calls and memory are.
        const bot = await createShared.mutateAsync(workspaceBotCreateBody(draft, owner.workspace_id));
        close();
        onCreated?.(bot);
        navigate(workspaceBotSettingsPath(bot.bot_id));
        return;
      }
      const bot = await create.mutateAsync(botCreateBody(draft));
      close();
      onCreated?.(bot);
      navigate(botChatPath(bot), { state: { workspaceId: bot.thread_workspace_id } });
    } catch (err) {
      const refusal = botRefusal(err);
      // A workspace bot's other 409s are said as a whole.
      const handleTaken = owner ? sharedHandleTaken(err) : refusal?.field === 'handle';
      if (owner && makersManagersOnly(err)) {
        setFormError(t('bots:create.makersManagers', { workspace: ownerName }));
      } else if (handleTaken) {
        field.refuseHandle(t('bots:create.handleTaken', { handle: field.handle }));
        handleRef.current?.focus();
      } else if (refusal?.field === 'model') {
        setModelError(refusal.message);
      } else {
        setFormError(apiErrorReason(err, t) ?? t('bots:create.failed'));
      }
    }
  };

  const form = step === 'look' ? (
    <NewBotLookPage look={look} name={trimmedName} onCancel={() => leavePage(false)} onDone={() => leavePage(true)} />
  ) : step === 'customize' ? (
    <CustomizePage apart={!!owner} setup={setup} options={options} onChange={changeSetup} onCancel={() => leavePage(false)} onDone={() => leavePage(true)} />
  ) : step === 'describe' ? (
    <DescribeStep
      description={description}
      onDescription={setDescription}
      presets={presets}
      preset={preset?.id ?? null}
      onPreset={pickPreset}
      asking={names.state.first}
      onContinue={() => void goToNames(false)}
      onNotSure={() => void goToNames(true)}
      onCancel={close}
      owner={ownerChoices.length > 0 ? (
        <WorkspacePicker choices={ownerChoices} value={owner} onChange={setOwner} disabled={!!names.state.first} />
      ) : undefined}
      sharedWith={owner ? ownerName : null}
    />
  ) : (
    <form className="flex flex-col gap-4" onSubmit={(e) => void submit(e)}>
      <NewBotLook
        look={look}
        name={trimmedName}
        disabled={sending}
        onEdit={() => setAt({ step: 'look', opened: look.made })}
        focusEdit={at.step === 'name' && at.returnTo === 'look'}
      />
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
          onClick={() => setAt({ step: 'describe' })}
          disabled={sending}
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
        shared={!!owner}
        sharedWith={owner ? ownerName : null}
        disabled={sending}
        livesIn={setup.livesIn}
        model={{ model: setup.model, effort: setup.effort }}
        modelError={modelError}
        onLivesIn={(livesIn) => changeSetup({ livesIn })}
        onModel={(choice) => { changeSetup(choice); setModelError(null); }}
        onLeave={close}
      />

      <StartOptions
        apart={!!owner}
        setup={setup}
        options={options}
        onCustomize={() => setAt({ step: 'customize', opened: setup })}
        focusCustomize={at.step === 'name' && at.returnTo === 'customize'}
        disabled={sending}
      />

      {owner && (
        <p data-testid="shared-bot-disclosure" className="rounded-lg border px-3 py-2.5 text-[0.8125rem] leading-relaxed" style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-secondary)' }}>
          {t('bots:create.sharedDisclosure', { workspace: ownerName })}
        </p>
      )}

      {formError && (
        <p role="alert" className="text-[0.8125rem]" style={{ color: 'var(--color-loss)' }}>{formError}</p>
      )}

      <StickyFooter>
        <Button type="button" variant="ghost" onClick={() => setAt({ step: 'describe' })} disabled={sending}>
          {t('common.back')}
        </Button>
        <Button type="submit" disabled={!canCreate} aria-busy={sending}>
          {sending ? t('bots:create.creating') : t('bots:create.submit')}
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
        // The look page widens the dialog, so the studio takes the two
        // columns it has on the settings page and fits without scrolling.
        className={cn(step === 'look' ? 'sm:max-w-3xl' : 'sm:max-w-lg', !isMobile && 'overflow-visible p-0')}
        style={{ backgroundColor: DIALOG_FILL, borderColor: 'var(--color-shell-edge, var(--color-border-muted))' }}
        // Escape in an open picker, or in the note on names, closes that, not
        // the dialog; on the look or Customize page it is that page's Cancel,
        // and the draft stays.
        onEscapeKeyDown={(e) => {
          if (e.target instanceof Element && e.target.closest('[data-composer-panel], [data-name-note]')) {
            e.preventDefault();
          } else if (step === 'look' || step === 'customize') {
            e.preventDefault();
            leavePage(false);
          }
        }}
      >
        <ComposerPopoverHost value={host}>
          {/* The body keeps its scrollbar's gutter while it fits too, so a
              page long enough to scroll never shifts what is in it. */}
          {isMobile ? body : (
            <div className="grid max-h-[85vh] gap-4 overflow-y-auto rounded-[inherit] p-6 [scrollbar-gutter:stable] *:min-w-0">{body}</div>
          )}
        </ComposerPopoverHost>
      </DialogContent>
    </Dialog>
  );
}
