import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import { Input } from '@/components/ui/input';
import { Textarea } from '@/components/ui/textarea';
import { clampWorkspaceName } from '@/pages/ChatAgent/utils/workspaceName';

export function WorkspaceDetailsFields({ name, description, setName, setDescription, autoFocus, disabled }: {
  name: string;
  description: string;
  setName: (name: string) => void;
  setDescription: (description: string) => void;
  autoFocus?: boolean;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const ids = { name: useId(), description: useId() };
  return (
    <>
      <div className="flex flex-col gap-1.5">
        <label htmlFor={ids.name} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {t('sharedWorkspace.create.name')}
        </label>
        <Input
          id={ids.name}
          value={name}
          onChange={(e) => setName(clampWorkspaceName(e.target.value))}
          placeholder={t('sharedWorkspace.create.namePlaceholder')}
          autoFocus={autoFocus}
          disabled={disabled}
        />
      </div>
      <div className="flex flex-col gap-1.5">
        <label htmlFor={ids.description} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
          {t('sharedWorkspace.create.purpose')}
          <span className="ml-1.5 font-normal" style={{ color: 'var(--color-text-tertiary)' }}>{t('common.optional')}</span>
        </label>
        <Textarea
          id={ids.description}
          value={description}
          onChange={(e) => setDescription(e.target.value.slice(0, 1000))}
          disabled={disabled}
          rows={2}
          className="min-h-[64px]"
        />
      </div>
    </>
  );
}
