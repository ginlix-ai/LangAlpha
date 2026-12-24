// What @supabase/ssr gets for `cookie`. See ../authJsStubs.ts. Its cookie
// storage parses and writes document.cookie with it only when given no
// getAll/setAll, and lib/supabase.ts always gives both.
function unavailable(name) {
    return function () {
        throw new Error(`cookie: ${name} is left out of this build, since lib/supabase.ts reads and writes cookies itself; see scripts/vite-plugins/authJsStubs.ts`);
    };
}
export const parse = unavailable('parse');
export const serialize = unavailable('serialize');
