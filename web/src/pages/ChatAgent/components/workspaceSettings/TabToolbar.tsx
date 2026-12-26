import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';

/** A tab's search and its actions, held at the top while the list scrolls
 *  under them, over the line that says how far its switches reach. */
export function TabToolbar({
  query,
  onQuery,
  placeholder,
  workspaceName,
  status,
  children,
}: {
  query: string;
  onQuery: (query: string) => void;
  placeholder: string;
  workspaceName: string;
  /** What an action here came to, in place of the standing line. */
  status?: string | null;
  children: ReactNode;
}) {
  const { t } = useTranslation();
  return (
    <div className="wss-toolbar">
      <div className="flex flex-wrap items-center gap-2">
        <input
          type="search"
          className="wss-search"
          value={query}
          placeholder={placeholder}
          aria-label={placeholder}
          onChange={(e) => onQuery(e.target.value)}
        />
        {children}
      </div>
      <p className="wss-status" role="status">
        {status ?? t('plugins:workspaceSettings.reach', { workspace: workspaceName })}
      </p>
    </div>
  );
}
