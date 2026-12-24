import type { WelcomeOfferPart } from '@/packs/slots/welcomeOffer';
import { useWelcomeOffer } from '../welcome/useWelcomeOffer';

const welcomeOffer: WelcomeOfferPart = { useOffer: useWelcomeOffer };

export default welcomeOffer;
