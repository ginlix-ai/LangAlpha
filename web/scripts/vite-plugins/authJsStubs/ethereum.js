// Loaded in place of @supabase/auth-js's dist/module/lib/web3/ethereum.js. See
// ../authJsStubs.ts. The app has no Ethereum sign-in, so each export throws if
// reached.
function unavailable(name) {
    return function () {
        throw new Error(`@supabase/auth-js: ${name} (Sign in with Ethereum) is left out of this build; see scripts/vite-plugins/authJsStubs.ts`);
    };
}
export const getAddress = unavailable('getAddress');
export const fromHex = unavailable('fromHex');
export const toHex = unavailable('toHex');
export const createSiweMessage = unavailable('createSiweMessage');
