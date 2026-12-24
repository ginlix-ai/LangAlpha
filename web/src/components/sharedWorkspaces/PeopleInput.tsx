import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useQuery } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { workspacePeople } from '@/api/sharedWorkspaces';
import { LookupFailure } from './LookupFailure';
import { MentionField } from './MentionField';
import { SelectionChip } from './SelectionField';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import { useAccount } from '@/hooks/useAccount';
import { useUser } from '@/hooks/useUser';
import { parseEmails, validAddress } from '@/lib/emailList';

export function PeopleInput({ id, hint, value, onChange, selected, exclude = [], onSelect, onRemove, busy }: {
  id: string;
  hint?: string;
  value: string;
  onChange: (value: string) => void;
  selected: string[];
  exclude?: string[];
  onRemove?: (email: string) => void;
  onSelect?: (emails: string[]) => void;
  busy: boolean;
}) {
  const { t } = useTranslation();
  const { user } = useUser();
  const { organization, teams } = useAccount();
  const teamIds = teams.map((team) => team.id);
  const [open, setOpen] = useState(false);
  const searching = open && !!value.trim();
  const directory = useQuery({
    queryKey: queryKeys.sharedWorkspaces.people(user?.user_id, organization?.id, teamIds),
    queryFn: () => workspacePeople(teamIds),
    enabled: searching && !!user,
    staleTime: 30_000,
    retry: false,
  });
  const query = value.trim().replace(/^@/, '').toLowerCase();
  const seen = new Set([...selected, ...exclude].map((email) => email.toLowerCase()));
  const matches: { name: string | null; email: string }[] = [];
  for (const person of searching ? directory.data ?? [] : []) {
    const email = person.email?.toLowerCase();
    if (!email || seen.has(email) || person.user_id === user?.user_id || person.active === false) continue;
    if (!email.includes(query) && !person.name?.toLowerCase().includes(query)) continue;
    seen.add(email);
    matches.push({ name: person.name, email });
    if (matches.length === 8) break;
  }
  const pick = (emails: string[]) => {
    if (onSelect) onSelect(emails);
    else onChange(emails[0]);
    setOpen(false);
  };
  return (
    <>
      <MentionField
        id={id}
        label={t('sharedWorkspace.create.people')}
        placeholder={t(onRemove && selected.length ? 'sharedWorkspace.create.shortPlaceholder' : 'sharedWorkspace.create.peoplePlaceholder')}
        busy={busy}
        open={open}
        setOpen={setOpen}
        value={value}
        onChange={(text) => {
          const emails = parseEmails(text);
          if (onSelect && /[,;\s]$/.test(text) && emails.length && emails.every(validAddress)) pick(emails);
          else onChange(text);
        }}
        onPaste={(e) => {
          const pasted = parseEmails(e.clipboardData.getData('text'));
          if (!onSelect || pasted.length < 2 || !pasted.every(validAddress)) return;
          const { selectionStart, selectionEnd } = e.currentTarget;
          const before = value.slice(0, selectionStart ?? value.length);
          const after = value.slice(selectionEnd ?? value.length);
          const emails = parseEmails([before, ...pasted, after].join(' '));
          // Let the browser handle a partial address so it stays editable.
          if (!emails.every(validAddress)) return;
          e.preventDefault();
          pick(emails);
        }}
        preferTyped={!!onSelect && validAddress(value)}
        onEnter={onSelect && validAddress(value) ? () => pick([value.trim()]) : undefined}
        onPick={(email) => pick([email])}
        empty={searching && directory.isSuccess && !directory.isFetching && !validAddress(value) ? t('sharedWorkspace.noMatches') : undefined}
        options={matches.map(({ name, email }) => ({
          id: email,
          content: (
            <>
              <PersonAvatar name={name} email={email} size={26} />
              <span className="min-w-0">
                {name && <span className="block truncate">{name}</span>}
                <span className="block truncate text-xs text-(--color-text-secondary)">{email}</span>
              </span>
            </>
          ),
        }))}
      >
        {onRemove && selected.map((email) => (
          <SelectionChip key={email} name={email} disabled={busy} onRemove={() => onRemove(email)} />
        ))}
      </MentionField>
      {value.trim() && directory.isError ? (
        <LookupFailure message={t('sharedWorkspace.peopleFailed')} busy={busy || directory.isFetching} retry={() => {
          document.getElementById(id)?.focus();
          void directory.refetch();
        }} />
      ) : hint && (
        <span id={`${id}-hint`} className="text-xs text-(--color-text-tertiary)">{hint}</span>
      )}
    </>
  );
}
