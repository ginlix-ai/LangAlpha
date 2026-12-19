// Loaded in place of @supabase/auth-js's dist/module/GoTrueAdminApi.js, so its
// imports resolve from there. See ../authJsStubs.ts.
//
// GoTrueClient builds one of these in its constructor and calls nothing on it
// but signOut, which is copied here unchanged; the build fails if auth-js's
// copy changes. The rest of the admin API needs a secret key, which a browser
// never holds, and `SupabaseAuth` types `auth.admin` away.
import { _request } from './lib/fetch';
import { resolveFetch } from './lib/helpers';
import { SIGN_OUT_SCOPES, } from './lib/types';
import { isAuthError } from './lib/errors';
export default class GoTrueAdminApi {
    constructor({ url = '', headers = {}, fetch, experimental, }) {
        this.url = url;
        this.headers = headers;
        this.fetch = resolveFetch(fetch);
        this.experimental = experimental !== null && experimental !== void 0 ? experimental : {};
    }
    async signOut(jwt, scope = SIGN_OUT_SCOPES[0]) {
        if (SIGN_OUT_SCOPES.indexOf(scope) < 0) {
            throw new Error(`@supabase/auth-js: Parameter scope must be one of ${SIGN_OUT_SCOPES.join(', ')}`);
        }
        try {
            await _request(this.fetch, 'POST', `${this.url}/logout?scope=${scope}`, {
                headers: this.headers,
                jwt,
                noResolveJson: true,
            });
            return { data: null, error: null };
        }
        catch (error) {
            if (isAuthError(error)) {
                return { data: null, error };
            }
            throw error;
        }
    }
}
