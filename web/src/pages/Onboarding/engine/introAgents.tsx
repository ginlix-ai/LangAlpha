import { useTranslation } from 'react-i18next';

/** The two agents' names in the scenes, translated like the intro copy beside
    the scene. */
export function useAgentNames() {
  const { t } = useTranslation();
  return {
    home: t('agents.chiefOfStaff'),
    worker: t('agents.analyst'),
  };
}
