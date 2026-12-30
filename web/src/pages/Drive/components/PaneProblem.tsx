import { useTranslation } from 'react-i18next';
import { HeaderButton } from '@/components/mcp/McpPrimitives';

/** A view that cannot show: why, and the way on (ask again, back to the current version, or to where it opens). */
export function PaneProblem({ line, onRetry, onBack, onOpen }: {
  line: string;
  onRetry?: () => void;
  onBack?: () => void;
  onOpen?: () => void;
}) {
  const { t } = useTranslation();
  return (
    <div className="drive-file-empty">
      <p>{line}</p>
      {onRetry && <HeaderButton onClick={onRetry}>{t('common.retry')}</HeaderButton>}
      {onOpen && <HeaderButton onClick={onOpen}>{t('drive:saveCopy.open')}</HeaderButton>}
      {onBack && <HeaderButton onClick={onBack}>{t('drive:versions.backToCurrent')}</HeaderButton>}
    </div>
  );
}
