import type { SignInMethodsPart } from '@/packs/slots/signInMethods';
import { SignInMethod, SignInNotice } from '../SignInMethod';

const signInMethods: SignInMethodsPart = { Method: SignInMethod, Notice: SignInNotice };

export default signInMethods;
