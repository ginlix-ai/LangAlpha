/** What the panel hands every section, kept apart from the components so they hot-reload. */
import type { DesktopSettings } from '@/lib/desktop';

export interface SectionProps {
  active: boolean;
  settings: Pick<DesktopSettings, 'menubar' | 'panel'>;
}
