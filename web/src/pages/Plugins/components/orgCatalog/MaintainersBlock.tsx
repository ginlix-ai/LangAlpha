import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { X } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { useAddCatalogMaintainer, useRemoveCatalogMaintainer } from '@/hooks/useOrgCatalog';
import type { CatalogItemDetail } from '@/types/orgCatalog';
import { PageButton } from '../pluginsPage/parts';
import '../secrets/vault.css';

/**
 * Who keeps an item: they publish its versions, choose which one is live and
 * may unpublish it. One who may manage them adds a member of the
 * organization by their exact email and removes any but the last.
 */
export function MaintainersBlock({ item }: { item: CatalogItemDetail }) {
  const { t } = useTranslation();
  const add = useAddCatalogMaintainer();
  const remove = useRemoveCatalogMaintainer();
  const [email, setEmail] = useState('');
  const can = item.rights.manage_maintainers;
  const last = item.maintainers.length <= 1;

  function submit(e: React.FormEvent) {
    e.preventDefault();
    const value = email.trim();
    if (!value) return;
    add.mutate({ itemId: item.item_id, email: value }, { onSuccess: () => setEmail('') });
  }

  return (
    <>
      <ul className="org-people">
        {item.maintainers.map((m) => {
          const name = m.name?.trim() || m.email || t('plugins:orgCatalog.history.someone');
          return (
            <li key={m.user_id} className="org-person">
              <span className="org-person-text">
                <span className="org-person-name">{name}</span>
                {m.email && m.email !== name && <span className="org-person-email">{m.email}</span>}
              </span>
              {can && !last && (
                <button
                  type="button"
                  className="vault-icon-btn tap-target"
                  disabled={remove.isPending}
                  aria-label={t('plugins:orgCatalog.maintainers.remove', { name })}
                  title={t('plugins:orgCatalog.maintainers.remove', { name })}
                  onClick={() => remove.mutate({ itemId: item.item_id, userId: m.user_id })}
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              )}
            </li>
          );
        })}
      </ul>
      {can && (
        <form className="org-add-person" onSubmit={submit}>
          <Input
            type="email"
            value={email}
            onChange={(e) => setEmail(e.target.value)}
            placeholder={t('plugins:orgCatalog.maintainers.emailPlaceholder')}
            aria-label={t('plugins:orgCatalog.maintainers.emailLabel')}
            disabled={add.isPending}
          />
          <PageButton type="submit" disabled={!email.trim() || add.isPending}>
            {t('plugins:orgCatalog.maintainers.add')}
          </PageButton>
        </form>
      )}
      {can && last && <p className="pp-note">{t('plugins:orgCatalog.maintainers.lastNote')}</p>}
    </>
  );
}
