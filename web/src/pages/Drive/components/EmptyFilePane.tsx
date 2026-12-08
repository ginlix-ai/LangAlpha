import { useTranslation } from 'react-i18next';
import { useDriveContext } from '../driveContext';
import { ClosePane } from './PaneFrame';

/**
 * The file's pane with nothing in it: the person was reading a file and went
 * to another folder, view or space, and the list stays the column it was
 * rather than widening and folding again at the next file. It says a file
 * picked in the list opens here, and closes where a file's header does.
 */
export function EmptyFilePane() {
  const { t } = useTranslation();
  const { pageAction } = useDriveContext();
  return (
    <section className="drive-file is-empty" aria-label={t('drive:pane.label')}>
      <div className="drive-file-head">
        <div className="drive-file-actions">
          {pageAction}
          <ClosePane label={t('drive:pane.close')} />
        </div>
      </div>
      <p className="drive-file-empty">{t('drive:pane.empty')}</p>
    </section>
  );
}
