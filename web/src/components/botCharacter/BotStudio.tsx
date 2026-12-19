/**
 * The studio: where a person makes a bot's look. A large preview with a strip
 * of the states it can show, Shuffle, "Describe it", and a row of choices per
 * part (body, colour, eyes, accessory, face, kit). The panda kit's own parts
 * show only with that kit. Controlled: it never reseeds from the name on its
 * own, so a parent that wants the look to follow the name until the person
 * picks a part passes `seededLook(name)` until `onChange` first fires.
 *
 * Its copy is the `bots` namespace (`studio.*`), so a lazy import of it lists
 * `bots` in `withCopy`.
 */
import { useId, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Shuffle } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { ChipGroup } from '@/components/ui/chip-group';
import { Input } from '@/components/ui/input';
import { SegmentedControl } from '@/components/ui/segmented-control';
import { BotCharacter } from './BotCharacter';
import {
  accessoriesFor, BOT_EYES, BOT_KITS, BOT_SHAPES, BOT_SHOWN_STATES, huesFor, seededLook, shuffledLook, withKit,
  type BotLook, type CharacterLook,
} from './look';
import { lookFromWords, namesAnyPart } from './lookFromWords';
import { HUE_FILL } from './palette';

export interface BotStudioPhotoUpload {
  /** The server can store a photo; off hides the upload (a photo already
   *  set can still give way to a character). */
  enabled: boolean;
  /** The image types the server takes, for the file picker. */
  types?: readonly string[];
  /** Stores the picked file as the bot's photo; the parent then passes the
   *  photo look back in. A promise keeps the studio busy until it settles;
   *  its failure is the parent's to say. */
  onUpload: (file: File) => void | Promise<void>;
}

export interface BotStudioProps {
  /** The look shown: a character, or the bot's photo. */
  look: BotLook;
  /** Every part picked, Shuffle and Apply hand the whole new look here. The
   *  studio never emits a photo look: a photo comes from `photoUpload`. */
  onChange: (look: CharacterLook) => void;
  /** The bot's name, the seed of the character a photo gives way to. */
  name: string;
  /** Absent: no upload. A photo shown always offers a character instead,
   *  which is an `onChange` like any pick. */
  photoUpload?: BotStudioPhotoUpload;
  /** The preview's size in px. */
  previewSize?: number;
}

function Part({ id, label, children }: { id: string; label: string; children: ReactNode }) {
  return (
    <div className="flex flex-col gap-1.5">
      <span id={id} className="text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>{label}</span>
      {children}
    </div>
  );
}

export function BotStudio({ look, onChange, name, photoUpload, previewSize = 168 }: BotStudioProps) {
  const { t } = useTranslation();
  const ids = useId();
  const [state, setState] = useState<(typeof BOT_SHOWN_STATES)[number]>('idle');
  const [words, setWords] = useState('');
  const [noMatch, setNoMatch] = useState<'none' | 'same' | null>(null);
  const [busy, setBusy] = useState(false);
  const fileRef = useRef<HTMLInputElement>(null);
  const photo = look.kind === 'photo' ? look : null;
  const character: CharacterLook = look.kind === 'character' ? look : seededLook(name);
  const photoOn = !!photoUpload?.enabled;
  // A photo whose address no longer loads draws the character, as the
  // avatar does, while it stays the look until the person picks another.
  const [brokenUrl, setBrokenUrl] = useState<string | null>(null);
  const photoShown = photo && photo.url !== brokenUrl ? photo : null;

  const set = (patch: Partial<CharacterLook>) => onChange({ ...character, ...patch });
  const apply = () => {
    const next = lookFromWords(words, character);
    const same = JSON.stringify(next) === JSON.stringify(character);
    setNoMatch(!same || !words.trim() ? null : namesAnyPart(words) ? 'same' : 'none');
    if (!same) onChange(next);
  };
  const run = (work: () => void | Promise<void>) => {
    setBusy(true);
    void Promise.resolve()
      .then(work)
      .catch(() => undefined)
      .finally(() => setBusy(false));
  };
  const pickFile = (file: File | undefined) => {
    if (!file || !photoUpload) return;
    run(() => photoUpload.onUpload(file));
  };

  const label = (part: string) => `${ids}-${part}`;
  const chip = (patch: Partial<CharacterLook>, size: number) => (
    <BotCharacter look={{ ...character, ...patch }} size={size} state="still" />
  );

  return (
    <div className="@container" data-testid="bot-studio">
      <div className="grid gap-4 @[34rem]:grid-cols-[minmax(0,1fr)_minmax(0,1.15fr)] @[34rem]:items-start">
        <div
          className="flex flex-col items-center gap-3 rounded-xl border px-3 py-4 text-center"
          style={{ borderColor: 'var(--color-border-muted)' }}
        >
          <div className="grid place-items-center" style={{ height: previewSize + 16 }} data-testid="bot-studio-preview">
            {photoShown ? (
              <img
                src={photoShown.url}
                alt=""
                width={previewSize * 0.8}
                height={previewSize * 0.8}
                className="rounded-full object-cover"
                style={{ width: previewSize * 0.8, height: previewSize * 0.8 }}
                onError={() => setBrokenUrl(photoShown.url)}
              />
            ) : (
              <BotCharacter look={character} size={previewSize} state={state} phase={0} />
            )}
          </div>
          {!photo && (
            <>
              <span id={label('state')} className="sr-only">{t('bots:studio.state')}</span>
              <div className="flex justify-center">
                <ChipGroup
                  mode="single"
                  name={label('state')}
                  value={state}
                  labelledBy={label('state')}
                  size="sm"
                  onChange={setState}
                  options={BOT_SHOWN_STATES.map((s) => ({ value: s, label: t(`bots:studio.states.${s}`) }))}
                />
              </div>
              <p className="min-h-[3em] max-w-sm text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }} aria-live="polite">
                {t(`bots:studio.stateHints.${state}`)}
              </p>
            </>
          )}
        </div>

        <div className="flex min-w-0 flex-col gap-3.5">
          {(photoOn || photo) && (
            <div className="flex flex-col gap-1.5">
              <span className="text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>{t('bots:studio.photo')}</span>
              <div className="flex flex-wrap items-center gap-2">
                {photoOn && (
                  <Button type="button" variant="outline" size="sm" disabled={busy} onClick={() => fileRef.current?.click()}>
                    {busy ? t('bots:studio.uploading') : photo ? t('bots:studio.changePhoto') : t('bots:studio.uploadPhoto')}
                  </Button>
                )}
                {photo && (
                  <Button type="button" variant="ghost" size="sm" disabled={busy} onClick={() => onChange(character)}>
                    {t('bots:studio.useCharacter')}
                  </Button>
                )}
                {photoOn && <input
                  ref={fileRef}
                  type="file"
                  accept={photoUpload?.types?.join(',') || 'image/*'}
                  className="sr-only"
                  tabIndex={-1}
                  aria-hidden="true"
                  data-testid="bot-studio-file"
                  onChange={(e) => {
                    pickFile(e.target.files?.[0]);
                    e.target.value = '';
                  }}
                />}
              </div>
              {photo && <p className="text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>{t('bots:studio.photoHint')}</p>}
            </div>
          )}

          {!photo && (
            <>
              <div className="flex flex-col gap-1.5">
                <div className="flex items-center justify-between gap-2">
                  <label htmlFor={label('describe')} className="text-xs font-medium" style={{ color: 'var(--color-text-secondary)' }}>
                    {t('bots:studio.describe')}
                  </label>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="tap-target -my-1 h-7 gap-1.5 px-2 text-xs"
                    style={{ color: 'var(--color-text-secondary)' }}
                    onClick={() => onChange(shuffledLook(character))}
                  >
                    <Shuffle aria-hidden="true" className="h-3.5 w-3.5" />
                    {t('bots:studio.shuffle')}
                  </Button>
                </div>
                <div className="flex gap-2">
                  <Input
                    id={label('describe')}
                    value={words}
                    autoComplete="off"
                    placeholder={t('bots:studio.describePlaceholder')}
                    aria-describedby={noMatch ? label('nomatch') : undefined}
                    onChange={(e) => {
                      setWords(e.target.value);
                      setNoMatch(null);
                    }}
                    onKeyDown={(e) => {
                      if (e.key !== 'Enter' || e.nativeEvent.isComposing) return;
                      e.preventDefault();
                      apply();
                    }}
                    className="h-10 min-w-0 flex-1"
                  />
                  <Button type="button" variant="outline" size="sm" className="h-10 shrink-0" onClick={apply}>
                    {t('bots:studio.apply')}
                  </Button>
                </div>
                {noMatch && (
                  <p id={label('nomatch')} className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                    {t(noMatch === 'same' ? 'bots:studio.describeSame' : 'bots:studio.describeNoMatch')}
                  </p>
                )}
              </div>

              <Part id={label('shape')} label={t('bots:studio.body')}>
                <ChipGroup
                  mode="single"
                  name={label('shape')}
                  value={character.shape}
                  labelledBy={label('shape')}
                  onChange={(shape) => set({ shape })}
                  options={BOT_SHAPES.map((shape) => ({ value: shape, label: t(`bots:studio.shapes.${shape}`), content: chip({ shape, accessory: 'none' }, 30) }))}
                />
              </Part>
              <Part id={label('hue')} label={t('bots:studio.color')}>
                <ChipGroup
                  mode="single"
                  name={label('hue')}
                  value={character.hue}
                  labelledBy={label('hue')}
                  onChange={(hue) => set({ hue })}
                  options={huesFor(character.kit).map((hue) => ({
                    value: hue,
                    label: t(`bots:studio.hues.${hue}`),
                    content: (
                      <span
                        className="block h-6 w-6 rounded-full"
                        style={{ background: HUE_FILL[hue].base, boxShadow: `inset 0 0 0 1px ${HUE_FILL[hue].shade}` }}
                      />
                    ),
                  }))}
                />
              </Part>
              <Part id={label('eyes')} label={t('bots:studio.eyes')}>
                <ChipGroup
                  mode="single"
                  name={label('eyes')}
                  value={character.eyes}
                  labelledBy={label('eyes')}
                  onChange={(eyes) => set({ eyes })}
                  options={BOT_EYES.map((eyes) => ({ value: eyes, label: t(`bots:studio.eyeKinds.${eyes}`) }))}
                />
              </Part>
              <Part id={label('accessory')} label={t('bots:studio.accessory')}>
                <ChipGroup
                  mode="single"
                  name={label('accessory')}
                  value={character.accessory}
                  labelledBy={label('accessory')}
                  onChange={(accessory) => set({ accessory })}
                  options={accessoriesFor(character.kit).map((accessory) => {
                    const text = t(`bots:studio.accessories.${accessory}`);
                    return accessory === 'none'
                      ? { value: accessory, content: <span className="px-2.5">{text}</span>, label: text }
                      : { value: accessory, label: text, content: chip({ shape: 'pebble', accessory, face: true }, 38) };
                  })}
                />
              </Part>
              <div className="flex flex-wrap gap-x-6 gap-y-3.5">
                <Part id={label('face')} label={t('bots:studio.face')}>
                  <SegmentedControl
                    value={character.face ? 'on' : 'off'}
                    labelledBy={label('face')}
                    onChange={(v) => set({ face: v === 'on' })}
                    options={[
                      { value: 'on', label: t('bots:studio.faceOn') },
                      { value: 'off', label: t('bots:studio.faceOff') },
                    ]}
                  />
                </Part>
                <Part id={label('kit')} label={t('bots:studio.kit')}>
                  <SegmentedControl
                    value={character.kit}
                    labelledBy={label('kit')}
                    onChange={(kit) => onChange(withKit(character, kit))}
                    options={BOT_KITS.map((kit) => ({ value: kit, label: t(`bots:studio.kits.${kit}`) }))}
                  />
                </Part>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
