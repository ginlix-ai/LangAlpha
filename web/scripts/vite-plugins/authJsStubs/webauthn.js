// Loaded in place of @supabase/auth-js's dist/module/lib/webauthn.js. See
// ../authJsStubs.ts. The app signs in with no passkey or WebAuthn factor, so
// each export throws if reached, except the class GoTrueClient's constructor
// builds, whose methods throw instead.
function unavailable(name) {
    return function () {
        throw new Error(`@supabase/auth-js: ${name} (WebAuthn) is left out of this build; see scripts/vite-plugins/authJsStubs.ts`);
    };
}
export const createCredential = unavailable('createCredential');
export const getCredential = unavailable('getCredential');
export const deserializeCredentialCreationOptions = unavailable('deserializeCredentialCreationOptions');
export const deserializeCredentialRequestOptions = unavailable('deserializeCredentialRequestOptions');
export const serializeCredentialCreationResponse = unavailable('serializeCredentialCreationResponse');
export const serializeCredentialRequestResponse = unavailable('serializeCredentialRequestResponse');
export const browserSupportsWebAuthn = unavailable('browserSupportsWebAuthn');
export const webAuthnAbortService = {
    createNewAbortSignal: unavailable('webAuthnAbortService.createNewAbortSignal'),
    cancelCeremony: unavailable('webAuthnAbortService.cancelCeremony'),
};
export class WebAuthnApi {
    constructor(client) {
        this.client = client;
        this.enroll = async () => unavailable('mfa.webauthn.enroll')();
        this.challenge = async () => unavailable('mfa.webauthn.challenge')();
        this.verify = async () => unavailable('mfa.webauthn.verify')();
        this.authenticate = async () => unavailable('mfa.webauthn.authenticate')();
        this.register = async () => unavailable('mfa.webauthn.register')();
    }
}
