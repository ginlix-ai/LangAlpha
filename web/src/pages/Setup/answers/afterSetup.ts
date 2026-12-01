import { OPENING_PATH } from '@/lib/appRoutes';
import { WELCOME } from '@/pages/Onboarding/registry/welcome';
import { WELCOME_PATH } from '@/pages/Onboarding/welcome/paths';

/** Where setup hands over once it is done: a pack's welcome flow, else the opening page. */
export const AFTER_SETUP_PATH = WELCOME ? WELCOME_PATH : OPENING_PATH;
