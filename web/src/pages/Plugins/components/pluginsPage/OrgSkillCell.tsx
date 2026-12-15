import { useTranslation } from 'react-i18next';
import { Building2, Layers } from 'lucide-react';
import { DropdownMenuItem, DropdownMenuSeparator } from '@/components/ui/dropdown-menu';
import type { SkillInfo } from '@/pages/ChatAgent/utils/api';
import { CellMenu, CellState } from '../surface/Surface';
import { SkillCell } from './componentCells';

/**
 * A skill the organization's catalog delivers, in Skills → Yours. Its
 * maintainers change it, so its menu keeps only the workspaces it runs in and
 * a way to its catalog item; a draft, which reaches only its publisher, says so.
 */
export function OrgSkillCell({
  skill,
  meta,
  onOpen,
  onOpenCatalogItem,
}: {
  skill: SkillInfo;
  meta?: string | null;
  onOpen: () => void;
  onOpenCatalogItem?: () => void;
}) {
  const { t } = useTranslation();
  return (
    <SkillCell
      name={skill.name}
      skill={skill}
      meta={meta}
      trailing={
        skill.catalog_draft ? (
          <CellState state="off" label={t('plugins:skillsPage.orgDraft', { v: skill.catalog_version ?? 0 })} />
        ) : undefined
      }
      onOpen={onOpen}
      menu={
        <CellMenu label={t('mcp:row.actionsAria', { name: skill.name })}>
          <DropdownMenuItem onSelect={onOpen}>
            <Layers className="h-3.5 w-3.5" />
            {t('plugins:skillsPage.workspaces')}
          </DropdownMenuItem>
          {onOpenCatalogItem && (
            <DropdownMenuItem onSelect={onOpenCatalogItem}>
              <Building2 className="h-3.5 w-3.5" />
              {t('plugins:skillsPage.openInCatalog')}
            </DropdownMenuItem>
          )}
          <DropdownMenuSeparator />
          <p className="pp-menu-note">{t('plugins:skillsPage.orgNote')}</p>
        </CellMenu>
      }
    />
  );
}
