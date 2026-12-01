import type { ChatViewPart } from '@/packs/slots/chatView';
import { PanelChartProvider } from '../chat/PanelChartProvider';

const chatView: ChatViewPart = { Provider: PanelChartProvider };

export default chatView;
