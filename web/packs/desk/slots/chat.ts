import type { ChatPart } from '@/packs/slots/chat';
import { planBlock } from '../chat/planBlock';

const chat: ChatPart = { blocks: { desk_plan: planBlock } };

export default chat;
