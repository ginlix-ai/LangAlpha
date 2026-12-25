import { useId, useState, type KeyboardEvent } from 'react';
import { useTranslation } from 'react-i18next';
import { ModalShell } from '@/components/ui/ModalShell';
import { useSkills } from '@/hooks/useSkills';
import { useWorkspaceMcpServers } from '@/hooks/useMcpServers';
import { ConnectorsTab } from './ConnectorsTab';
import { SkillsTab } from './SkillsTab';
import './workspaceSettings.css';

const TABS = ['connectors', 'skills'] as const;
type Tab = (typeof TABS)[number];

/** Held at one height, so the tabs and a fold move nothing above them. */
const HEIGHT = 760;

/**
 * What one workspace uses: its connectors and its skills. A window of its own,
 * apart from the computer's settings, because these switches belong to this
 * workspace and a computer's belong to every workspace on it.
 */
export function WorkspaceSettings({
  workspaceId,
  workspaceName,
  onClose,
}: {
  workspaceId: string;
  workspaceName: string;
  onClose: () => void;
}) {
  const { t } = useTranslation();
  const titleId = useId();
  const tabId = useId();
  const [tab, setTab] = useState<Tab>('connectors');
  const [covered, setCovered] = useState(false);
  const { data: connectors } = useWorkspaceMcpServers(workspaceId);
  const { data: skills } = useSkills({ workspaceId, includeDisabled: true });
  const label = { connectors: t('plugins:tabs.mcp'), skills: t('plugins:tabs.skills') };
  const count = { connectors: connectors?.servers.length, skills: skills?.length };
  const Content = tab === 'connectors' ? ConnectorsTab : SkillsTab;

  function onArrow(e: KeyboardEvent<HTMLDivElement>) {
    if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
    e.preventDefault();
    const next = tab === 'connectors' ? 'skills' : 'connectors';
    setTab(next);
    e.currentTarget.querySelector<HTMLButtonElement>(`[data-tab="${next}"]`)?.focus();
  }

  return (
    <ModalShell
      labelId={titleId}
      width="table"
      anchor="top"
      density="reading"
      fixedHeight={HEIGHT}
      covered={covered}
      onClose={onClose}
      header={
        <div className="wss-head">
          <h2 id={titleId} data-slot="dialog-title" data-bracket="title">{workspaceName}</h2>
          <div
            role="tablist"
            tabIndex={-1}
            aria-label={t('chatView:chat.workspaceSettings')}
            className="wss-tabs"
            onKeyDown={onArrow}
          >
            {TABS.map((key) => (
              <button
                key={key}
                type="button"
                role="tab"
                id={`${tabId}-${key}`}
                data-tab={key}
                aria-selected={tab === key}
                aria-controls={`${tabId}-panel`}
                tabIndex={tab === key ? 0 : -1}
                onClick={() => setTab(key)}
              >
                {label[key]} {count[key] !== undefined && <span className="wss-count">{count[key]}</span>}
              </button>
            ))}
          </div>
        </div>
      }
    >
      <div role="tabpanel" id={`${tabId}-panel`} aria-labelledby={`${tabId}-${tab}`}>
        <Content
          workspaceId={workspaceId}
          workspaceName={workspaceName}
          onClose={onClose}
          onCovered={setCovered}
        />
      </div>
    </ModalShell>
  );
}
