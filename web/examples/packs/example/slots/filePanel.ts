import type { FilePanelPart } from '@/packs/slots/filePanel';
import { paperSource } from '../paperAccount';

// No tab of its own: the sample only serves an account another pack's chart tab can replay.
const filePanel: FilePanelPart = { tabs: {}, bodies: {}, sources: [paperSource] };

export default filePanel;
