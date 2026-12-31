/**
 * Move a whole computer to another one: pick where, read what the backup
 * misses, then move.
 *
 * The server does the work once each step is accepted, so the dialog follows
 * the move itself: closing stops nothing, and reopening shows it where it is,
 * or the report still waiting to be read. How one ended when nobody was
 * looking is told by `ComputerMoveOutcomes`.
 */
import { useId, useState, type ReactElement, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { CheckCircle2, CircleAlert, Undo2 } from 'lucide-react';

import { apiErrorObject } from '@/api/errors';
import { Button } from '@/components/ui/button';
import { InfoHint } from '@/components/ui/info-hint';
import { Loader } from '@/components/ui/loader';
import { ModalShell } from '@/components/ui/ModalShell';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { AnimatePresence } from '@/lib/framer';
import { monthDay } from '@/lib/format';
import type { Computer, ComputerCreate, ComputerMove, ComputerMoveTarget } from '@/types/api';

import { runningOnComputer, useComputerActions, useStopFirst, type RunningThread } from '../hooks/useComputerActions';
import {
  isComputerMoveOpen,
  isComputerMoveRunning,
  targetOf,
  useCancelComputerMove,
  useComputerMove,
  useComputerMoveNeeds,
  useGoOnWithComputerMove,
  useMoveComputer,
} from '../hooks/useComputerMove';
import { useComputerProviders, useComputers } from '../hooks/useComputers';
import { useComputerSource } from '../hooks/useComputerSource';
import { useProviderGate } from '../hooks/useProviderGate';
import { useThisMacAvailability } from '../hooks/useRemoteControl';
import { useTierQuota } from '../hooks/useTierQuota';
import { useShowMove } from '../hooks/useWorkspaceMove';
import { computerNameTakenMessage } from '../utils/computerName';
import { homeEligibility, liveComputers, ownConnection, ownMachineOffline, statusIsConnection } from '../utils/computerStatus';
import { denialMessage } from '../utils/denialMessage';
import { folderMarkedOwner } from '../utils/sshLimit';
import { createRefusalMessage } from './addComputer';
import { backupDay } from './backupAge';
import { computerOption } from './computerOption';
import { ComputerSelect } from './ComputerSelect';
import CreateComputerDialog from './CreateComputerDialog';
import KeepAwakeDialog from './KeepAwakeDialog';
import { unsavedReasonLabel } from './filePanel/unsavedReason';
import { computerMoveTargetName, freeBytes, neededBytes } from './computerMoveText';
import { providerLabel, providerManagesSpec, providerOptions, takesMoveFrom } from './providerUi';
import { SizeRefusal } from './specPicker';

/** The pick that is not a computer there is. */
const NEW = 'new';
const KEPT_MS = 7 * 24 * 60 * 60 * 1000;

/** What the user is choosing while no move is shown. */
type Step = 'pick' | 'setup' | 'back';

/** What was asked of the server, kept with its refusal so the way past it asks the same again. */
type Ask =
  | { target: ComputerMoveTarget; fromBackup?: boolean; without?: never }
  | { moveId: string; without: number; target?: never; fromBackup?: never };

interface MoveComputerDialogProps {
  computer: Computer;
  /** Opened to go back to the computer its last move left. */
  back?: boolean;
  /** Opened over another dialog. */
  stacked?: boolean;
  onClose: () => void;
}

function MoveComputerDialog({ computer, back = false, stacked = false, onClose }: MoveComputerDialogProps) {
  const { t, i18n } = useTranslation();
  const locale = useLocale();
  const now = useNow(60_000);
  const titleId = useId();
  const id = computer.computer_id;
  const name = computer.name;
  useShowMove(id);

  const start = useMoveComputer(id);
  const go = useGoOnWithComputerMove(id);
  const cancel = useCancelComputerMove(id);
  const room = useStopFirst();
  // A machine of the user's own is added first, then moved to as any other.
  const { create } = useComputerActions();
  const busy = create.isPending || start.isPending || go.isPending || cancel.isPending || room.stopping;

  const { data: read, isPending } = useComputerMove(id);
  // One under way is shown from the row until it is read. One that had ended
  // before this opened is old news.
  const [followed, setFollowed] = useState(() => (isComputerMoveOpen(computer.move) ? computer.move.move_id : null));
  // A report left for the choices is not taken up again.
  const [left, setLeft] = useState<string | null>(null);
  if (isComputerMoveOpen(read) && read.move_id !== followed && (isComputerMoveRunning(read) || read.move_id !== left)) {
    setFollowed(read.move_id);
  }
  const [step, setStep] = useState<Step>(back ? 'back' : 'pick');
  const move = read?.move_id === followed && read?.phase !== 'cancelled' ? read ?? null : null;
  // Kept while it is asked again, so what it says stands until there is an
  // answer; not past where the move was then, as when another tab went on.
  const at = move ? `${move.move_id}:${move.phase}` : null;
  const [lastRefusal, setRefused] = useState<{ error: unknown; ask: Ask; at: string | null } | null>(null);
  const refused = lastRefusal?.at === at ? lastRefusal : null;

  const { data: computerData } = useComputers();
  const computers = liveComputers(computerData?.computers).filter((c) => c.computer_id !== id);
  const { data: providerData, isPending: providersPending } = useComputerProviders({ enabled: true });
  const { data: needs } = useComputerMoveNeeds(id);
  const sourceOf = useComputerSource(computers, { enabled: true });
  const hosted = providerManagesSpec(computer.kind);
  const makes = (providerData?.providers ?? []).filter((p) => takesMoveFrom(p.kind, computer.kind));
  const thisMac = useThisMacAvailability({ enabled: true });
  const { data: quota } = useTierQuota({ enabled: true });
  const planGate = useProviderGate(quota);
  // The new one takes a cloud computer's place, and is one more beside a machine of the user's own.
  const kinds = providerOptions(t, makes, hosted ? { ...planGate, atCap: false } : planGate);
  const makesNone = kinds.every((k) => k.disabled);
  const options = [
    ...(kinds.length ? [{
      value: NEW, title: t('computer.newComputer'), disabled: makesNone,
      facts: makesNone ? [kinds[0].note ?? ''] : [...new Set(kinds.map((k) => k.title))],
    }] : []),
    ...computers.map((c) => {
      const card = computerOption(t, c, sourceOf(c));
      // Its status says so: a machine of the user's own that is away, or whose setup never finished.
      const option = ownMachineOffline(c) || (statusIsConnection(c) && !c.provider_ref) ? { ...card, disabled: true } : card;
      // Home comes along from the primary.
      if (computer.is_primary && homeEligibility(c).backupOff) return { ...option, disabled: true, facts: [t('computers:computer.removeHome.backupOff')] };
      const free = c.disk?.free_bytes;
      if (option.disabled || !needs || free === undefined || free >= needs.beside_bytes) return option;
      // Why it is held, in place of what it is.
      return { ...option, disabled: true, facts: [t('computers:computer.move.noRoom', { needs: neededBytes(needs.beside_bytes, locale), free: freeBytes(free, locale) })] };
    }),
  ];
  const open = options.filter((o) => !o.disabled);
  const [picked, setPicked] = useState<string | null>(null);
  // One just added stays picked while it is set up, rather than hand its place to another.
  const selected = options.some((o) => o.value === picked) ? picked : open[0]?.value ?? null;
  const ready = open.some((o) => o.value === selected);
  // This Mac, just added: asked once whether it stays awake.
  const [asksAwake, setAsksAwake] = useState<string | null>(null);

  const send = (ask: Ask, stopRunning = false) => {
    cancel.reset();
    const onError = (error: unknown) => setRefused({ error, ask, at });
    if (ask.target) {
      start.mutate({ target: ask.target, fromBackup: ask.fromBackup, stopRunning }, {
        onError,
        onSuccess: (accepted) => {
          setRefused(null);
          setFollowed(accepted.move_id);
        },
      });
    } else {
      go.mutate({ moveId: ask.moveId, without: ask.without, stopRunning }, { onError, onSuccess: () => setRefused(null) });
    }
  };
  const again = (from: ComputerMove) => {
    const target = targetOf(from, computers);
    if (target) send({ target, fromBackup: from.from_backup });
    else choose('pick');
  };
  const choose = (next: Step) => {
    setRefused(null);
    create.reset();
    setStep(next);
    // It still waits on the server until another move replaces it.
    if (followed) setLeft(followed);
    setFollowed(null);
  };
  const cancelMove = (from: ComputerMove) => {
    setRefused(null);
    cancel.mutate(from.move_id, { onSuccess: onClose });
  };

  // Where it goes is said for as long as it is followed: a report can be read long after the pick.
  const to = move ? computerMoveTargetName(move, computers, t) : '';
  const titleText = (move ? move.back : step === 'back') ? t('computers:computer.move.titleBack', { name })
    : to ? t('computers:computer.move.titleTo', { name, target: to }) : t('computers:computer.move.title', { name });
  const title = <span className="block truncate" title={titleText}>{titleText}</span>;
  const refusedAs = apiErrorObject(refused?.error);
  const running = runningOnComputer(refused?.error);
  const heldByWork = refusedAs?.code === 'turn_active' || refusedAs?.code === 'command_running';
  // Out of reach: refused at once, or found to be while its backup ran.
  const lost = refusedAs?.code === 'source_unavailable'
    ? { at: refusedAs.backup_at as string | null, target: refused?.ask.target ?? null }
    : !refused && move?.phase === 'failed' && move.error?.code === 'source_unavailable' && !move.from_backup
      ? { at: move.backup_at, target: targetOf(move, computers) }
      : null;
  const notCancelled = isComputerMoveOpen(move) ? cancel.error : null;
  const nameTaken = create.error ? computerNameTakenMessage(create.error, t) : null;
  const error = notCancelled ? denialMessage(notCancelled, t)
    : !refused || heldByWork || lost ? null : denialMessage(refused.error, t);

  // Its form opens over the choices, which step back for it and keep the page dimmed.
  // It lays out by whether this Mac is a computer already, so it waits to know.
  const settingUp = step === 'setup' && thisMac.settled && !move && !heldByWork && !lost;

  const close = <Button type="button" variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>;
  const main = (label: string, onClick: () => void, disabled = false) => (
    <Button type="button" onClick={onClick} disabled={busy || disabled} aria-busy={start.isPending || go.isPending}>{label}</Button>
  );

  let body: ReactNode;
  let buttons: ReactNode;
  // What is in the way, beside the buttons.
  let refusal: string | null = error;
  if (heldByWork) {
    body = <RunningList running={running} />;
    buttons = (
      <>
        <Button type="button" variant="ghost" onClick={() => setRefused(null)} disabled={busy}>{t('common.back')}</Button>
        {main(running.length ? t('computers:computer.move.stopChats', { count: running.length }) : t('computers:computer.move.stopWork'), () => refused && send(refused.ask, true))}
      </>
    );
  } else if (lost) {
    const { target } = lost;
    const day = backupDay(lost.at, i18n.language, now);
    body = (
      <Status icon={<Failed />} title={t('computers:computer.move.unreachable', { name })}
        detail={day ? t('computers:computer.move.lastBackup', { when: day }) : t('computers:computer.move.noBackup')} />
    );
    buttons = (
      <>
        {close}
        {day && target
          ? main(t('computers:computer.move.useBackup'), () => send({ target, fromBackup: true }))
          : main(t('computers:computer.move.tryAgain'), () => (target ? send({ target }) : choose('pick')))}
      </>
    );
  } else if (!move && (isPending && isComputerMoveOpen(computer.move) || step !== 'back' && providersPending)) {
    body = <Status icon={<Loader size={14} />} title={t('computers:computer.loading')} detail="" />;
    buttons = close;
  } else if (!move) {
    if (step === 'back' && computer.kept) {
      body = (
        <Status icon={<Undo2 className="h-4 w-4 text-(--color-text-tertiary)" />} title={t('computers:computer.move.toKept', { provider: providerLabel(computer.kept.kind, t) })}
          detail={t('computers:computer.move.comesAlong')} />
      );
      buttons = <>{close}{main(t('computers:computer.move.continue'), () => send({ target: { back: true } }))}</>;
    } else {
      body = options.length
        ? <ComputerSelect options={options} value={selected} onChange={setPicked} label={t('computers:computer.move.to')} disabled={busy} />
        : <Status icon={<Failed />} title={t('computers:computer.move.nowhere')} detail="" />;
      buttons = <>{close}{main(t('computers:computer.move.continue'), () => (selected === NEW ? choose('setup') : selected && send({ target: { computer_id: selected } })), !ready)}</>;
    }
  } else if (isComputerMoveRunning(move)) {
    const total = move.total_count || computer.workspace_count || 0;
    const backingUp = move.phase === 'backing_up';
    body = (
      <Status icon={<Loader size={14} />}
        title={move.phase === 'starting'
          ? t('computers:computer.move.starting', { provider: providerLabel(move.target_kind ?? '', t) })
          : t(backingUp ? 'computers:computer.move.backingUp' : 'computers:computer.move.moving')}
        detail={move.phase === 'starting' ? t('computers:computer.move.copied') : total ? t('computers:computer.move.progress', { n: Math.min(move.done_count + 1, total), total }) : ''} />
    );
    buttons = (
      <>
        {move.phase !== 'starting' && (
          <Button type="button" variant="ghost" onClick={() => cancelMove(move)} disabled={busy} aria-busy={cancel.isPending}>
            {t('workspace.move.cancel')}
          </Button>
        )}
        <Button type="button" onClick={onClose}>{t('computers:computer.move.background')}</Button>
      </>
    );
  } else if (move.phase === 'ready' && move.report) {
    const { report } = move;
    const short = report.needs_bytes !== null && report.has_bytes !== null && report.needs_bytes > report.has_bytes;
    const n = report.unsaved_count;
    body = <Report computer={computer} move={move} now={now} busy={busy} onAgain={() => again(move)} />;
    if (short) {
      refusal = t(move.target_kind ? 'computers:computer.move.noFit' : 'computers:computer.move.noRoom', {
        needs: neededBytes(report.needs_bytes ?? 0, locale), free: freeBytes(report.has_bytes ?? 0, locale),
      });
    }
    buttons = (
      <>
        <Button type="button" variant="ghost" onClick={() => cancelMove(move)} disabled={busy}>{t('common.cancel')}</Button>
        {short
          ? main(t(move.target_kind ? 'computers:computer.move.changeSize' : 'computers:computer.move.chooseAnother'), () => choose(move.target_kind ? 'setup' : 'pick'))
          : main(n ? t('computers:computer.move.without', { count: n }) : t('workspace.move.submit'), () => send({ moveId: move.move_id, without: n }))}
      </>
    );
  } else if (move.phase === 'done') {
    const target = computerMoveTargetName(move, computers, t);
    const inPlace = move.target_computer_id === null;
    const kept = inPlace ? computer.kept : null;
    body = (
      <Status icon={<CheckCircle2 className="h-4 w-4" style={{ color: 'var(--color-success)' }} />}
        title={t('workspace.move.done', { computer: target })}
        detail={kept
          ? t('computers:computer.move.oldKept', { date: monthDay(new Date(kept.until), locale) })
          : inPlace ? '' : t(hosted ? 'computers:computer.move.leftEmpty' : 'computers:computer.move.filesStay', { name })} />
    );
    buttons = (
      <>
        {kept && <Button type="button" variant="ghost" onClick={() => choose('back')}>{t('computers:computer.move.back')}</Button>}
        <Button type="button" onClick={onClose}>{t('common.close')}</Button>
      </>
    );
  } else {
    // Failed: what went wrong, and that nothing came of it where that is so.
    const message = move.error?.message ?? t('computers:computer.move.failed');
    body = (
      <Status icon={<Failed />} wraps title={t('workspace.move.failedTitle', { name: move.error?.workspace_name ?? name })} detail={message} />
    );
    buttons = <>{close}{main(t('computers:computer.move.tryAgain'), () => again(move))}</>;
  }

  return (
    <>
      <ModalShell labelId={titleId} title={title} onClose={onClose} closeDisabled={busy} covered={settingUp || !!asksAwake} stacked={stacked}
        width="standard" density="form" anchor="top"
        footer={
          <div className="computer-move-foot flex flex-wrap items-center justify-end gap-2">
            {refusal && <SizeRefusal>{refusal}</SizeRefusal>}
            <div className="flex shrink-0 items-center gap-2">{buttons}</div>
          </div>
        }>
        {/* As tall as the choice of a computer, so one step gives way to the next in place. */}
        <div className="flex min-h-[84px] flex-col gap-4">{body}</div>
      </ModalShell>
      <AnimatePresence propagate>
        {settingUp && (
          <CreateComputerDialog
            moving={{ title: t('computers:computer.move.title', { name }), computer, replaced: hosted, needsBytes: needs?.new_bytes ?? null }}
            onClose={() => { if (!busy) choose('pick'); }}
            onSubmit={(form, stopFirst) => {
              if (form.ssh) {
                create.mutate(form, {
                  onSuccess: (row) => {
                    choose('pick');
                    setPicked(row.computer_id);
                    if (ownConnection(row)?.keepAwake === 'unasked') setAsksAwake(row.computer_id);
                  },
                });
                return;
              }
              const target = newTarget(form);
              if (target) room.run(stopFirst, () => send({ target }));
            }}
            nameError={nameTaken}
            onNameEdit={refused || nameTaken ? () => { setRefused(null); create.reset(); } : undefined}
            takeOver={folderMarkedOwner(create.error)}
            busy={busy}
            error={room.error ? denialMessage(room.error, t) : create.error && !nameTaken ? createRefusalMessage(create.error, t) : error}
          />
        )}
      </AnimatePresence>
      <AnimatePresence propagate>
        {asksAwake && <KeepAwakeDialog computerId={asksAwake} onClose={() => setAsksAwake(null)} />}
      </AnimatePresence>
    </>
  );
}

/** The new computer a form described, as the move takes it. */
function newTarget({ kind, name, resource_tier, spec }: ComputerCreate): ComputerMoveTarget | null {
  return kind ? { new: { kind, name, ...(spec ? { spec } : { resource_tier }) } } : null;
}

/** The files at risk, and what no backup holds. */
function Report({ computer, move, now, busy, onAgain }: { computer: Computer; move: ComputerMove; now: number; busy: boolean; onAgain: () => void }) {
  const { t } = useTranslation();
  const locale = useLocale();
  const { report } = move;
  if (!report) return null;
  const n = report.unsaved_count;
  const hosted = providerManagesSpec(computer.kind);
  const inPlace = hosted && move.target_computer_id === null;
  const leaves = [
    { key: 'packages', names: report.packages },
    { key: 'outside', names: report.outside },
    { key: 'caches', names: report.left_out },
  ].filter((l) => l.names.length > 0);
  const date = monthDay(new Date(now + KEPT_MS), locale);
  const kept = inPlace
    ? t(leaves.length ? 'computers:computer.move.keptUntil' : 'computers:computer.move.oldKept', { date })
    : leaves.length ? t(hosted ? 'computers:computer.move.staysHosted' : 'computers:computer.move.stays', { name: computer.name, date }) : null;
  const day = backupDay(report.backup_at, locale, now);
  if (!n && !leaves.length && !move.from_backup) {
    return <Status icon={<CheckCircle2 className="h-4 w-4" style={{ color: 'var(--color-success)' }} />} title={t('computers:computer.move.saved')} detail={kept ?? ''} />;
  }
  return (
    <>
      <section className="flex flex-col gap-1.5">
        <div className="flex h-7 items-center gap-2 text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {n ? <Failed /> : <CheckCircle2 className="h-4 w-4 shrink-0" style={{ color: 'var(--color-success)' }} />}
          {move.from_backup ? t('computers:computer.move.fromBackup', { when: day }) : t(n ? 'computers:computer.move.unsaved' : 'computers:computer.move.saved')}
          {n > 0 && <span className="tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>{n}</span>}
          {n > 0 && (
            <Button type="button" variant="outline" size="sm" className="ms-auto h-7 shrink-0 px-2.5 text-xs" onClick={onAgain} disabled={busy}>
              {t('computers:computer.move.again')}
            </Button>
          )}
        </div>
        {n > 0 && (
          <ShortList label={t('computers:computer.move.unsaved')} total={n}
            rows={report.unsaved.map((f) => (
              <div key={`${f.workspace_id}/${f.path}`} className="flex items-baseline gap-3" title={`${f.workspace}/${f.path}\n${unsavedReasonLabel(t, f, locale)}`}>
                <FileName path={`${f.workspace}/${f.path}`} />
                <span className="shrink-0" style={{ color: 'var(--color-text-secondary)' }}>
                  {t(`computers:computer.move.why.${f.reason}`, { defaultValue: t('computers:computer.move.why.failed') })}
                </span>
              </div>
            ))} />
        )}
        {move.from_backup && <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>{t('computers:computer.move.sinceBackup')}</p>}
      </section>
      {leaves.length > 0 && (
        <section className="flex flex-col gap-1.5">
          <div className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>{t('computers:computer.move.notMoved')}</div>
          <dl className="grid grid-cols-[auto_minmax(0,1fr)] gap-x-4 gap-y-1.5 text-xs">
            {leaves.map(({ key, names }) => <Left key={key} label={t(`computers:computer.move.${key}`)} names={names} />)}
          </dl>
        </section>
      )}
      {kept && <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>{kept}</p>}
    </>
  );
}

/** Its folders give way first and its end never does, which is what tells two exports apart. */
function FileName({ path }: { path: string }) {
  const cut = path.lastIndexOf('/') + 1;
  const file = path.slice(cut);
  return (
    <span className="flex min-w-0 flex-1 font-mono" style={{ color: 'var(--color-text-primary)' }}>
      <span className="min-w-0 shrink-[9999] truncate" style={{ color: 'var(--color-text-tertiary)' }}>{path.slice(0, cut)}</span>
      <span className="min-w-0 truncate">{file.slice(0, -14)}</span>
      <span className="shrink-0">{file.slice(-14)}</span>
    </span>
  );
}

/** What stays behind, by name: as many as fit, a count of the rest, and all of them a tap away. */
function Left({ label, names }: { label: string; names: string[] }) {
  const id = useId();
  const more = names.length - 2;
  return (
    <>
      <dt className="flex items-center gap-1" style={{ color: 'var(--color-text-secondary)' }}>
        {label}
        {more > 0 && <InfoHint id={id} name={label}><span className="line-clamp-12">{names.join(', ')}</span></InfoHint>}
      </dt>
      <dd className="flex min-w-0 gap-1.5" style={{ color: 'var(--color-text-primary)' }}>
        <span className="truncate">{names.slice(0, 2).join(', ')}</span>
        {more > 0 && <span className="shrink-0 tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>+{more}</span>}
      </dd>
    </>
  );
}

/** Rows a list shows where it stands. */
const ROWS = 5;

/** A few rows whole, and the others a press away, so the dialog never scrolls for them. */
function ShortList({ label, rows, total }: { label: string; rows: ReactElement[]; total: number }) {
  const { t } = useTranslation();
  const shown = rows.length > ROWS ? ROWS - 1 : rows.length;
  const more = total - shown;
  const beyond = total - rows.length;
  return (
    <ul aria-label={label} className="flex flex-col gap-1.5 rounded-md border px-3 py-2 text-xs"
      style={{ borderColor: 'var(--color-border-muted)', color: 'var(--color-text-primary)' }}>
      {rows.slice(0, shown).map((row) => <li key={row.key}>{row}</li>)}
      {more > 0 && (
        <li className="flex">
          <Popover>
            <PopoverTrigger asChild>
              <button type="button" className="tap-target tabular-nums underline underline-offset-2 text-(--color-text-secondary) hover:text-(--color-text-primary)">
                {t('computers:homePlacement.andMore', { count: more })}
              </button>
            </PopoverTrigger>
            <PopoverContent align="start" className="max-h-[min(280px,var(--radix-popover-content-available-height))] w-[min(440px,calc(100vw-32px))] overflow-y-auto p-3">
              <ul aria-label={label} className="flex flex-col gap-1.5 text-xs">
                {rows.slice(shown).map((row) => <li key={row.key}>{row}</li>)}
                {beyond > 0 && <li className="tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>+{beyond}</li>}
              </ul>
            </PopoverContent>
          </Popover>
        </li>
      )}
    </ul>
  );
}

function RunningList({ running }: { running: readonly RunningThread[] }) {
  const { t } = useTranslation();
  return (
    <section className="flex flex-col gap-1.5">
      <div className="flex h-7 items-center gap-2 text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
        <CircleAlert className="h-4 w-4 shrink-0" style={{ color: 'var(--color-warning)' }} />
        {t('computers:computer.move.stillRunning')}
        {running.length > 0 && <span className="tabular-nums" style={{ color: 'var(--color-text-tertiary)' }}>{running.length}</span>}
      </div>
      {running.length > 0 && (
        <ShortList label={t('computers:computer.move.stillRunning')} total={running.length}
          rows={running.map((r, i) => <div key={r.thread_id ?? i} className="truncate" title={r.title ?? undefined}>{r.title || t('nav.untitledThread', 'Untitled')}</div>)} />
      )}
      <p className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>{t('computers:computer.move.unfinished')}</p>
    </section>
  );
}

/** One box of one height for every state the move passes through. */
function Status({ icon, title, detail, wraps = false }: { icon: ReactNode; title: string; detail: string; wraps?: boolean }) {
  return (
    <div className="flex flex-1 items-center rounded-md px-3 py-2.5 text-sm" role="status" aria-live="polite"
      style={{ backgroundColor: 'var(--color-bg-card)', color: 'var(--color-text-primary)' }}>
      <span className="flex min-w-0 items-start gap-2">
        <span className="grid h-5 w-4 shrink-0 place-items-center text-(--color-accent-primary)">{icon}</span>
        <span className="flex min-w-0 flex-col gap-0.5">
          <span className="truncate font-medium" title={title}>{title}</span>
          {detail && <span className={wraps ? 'text-xs' : 'truncate text-xs tabular-nums'} style={{ color: 'var(--color-text-secondary)' }}>{detail}</span>}
        </span>
      </span>
    </div>
  );
}

function Failed() {
  return <CircleAlert className="h-4 w-4 shrink-0" style={{ color: 'var(--color-icon-danger)' }} />;
}

export default MoveComputerDialog;
