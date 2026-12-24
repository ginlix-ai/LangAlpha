// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { namespaceReads } from '../../../scripts/packNamespaceReads';

/**
 * The probe scripts/check-pack-boundary.mjs runs over a bundle built without
 * a pack, here over planted code: it finds every way the app reads a
 * namespace, and not the namespace's name used as an ordinary word.
 */

const PACK = ['orders', 'dashboard', 'marketView'];
const KNOWN = new Set(['translation', 'settings', 'setup', 'intros', ...PACK]);
const reads = (code: string) => namespaceReads(code, PACK, KNOWN).map(({ ns, shape }) => `${ns} ${shape}`);

describe('namespaceReads', () => {
  it.each([
    ['a key with its namespace', 'e(`orders:detail.title`)', 'orders key'],
    ['useTranslation in source', "const { t } = useTranslation('dashboard');", 'dashboard useTranslation'],
    ['useTranslation through an interop call', '(0,r.useTranslation)(["settings","orders"])', 'orders useTranslation'],
    ['useTranslation minified', 'let{t:a}=h(`marketView`),[b,c]=(0,C.useState)(0)', 'marketView t from a call'],
    ['useTranslation minified, t not first', '{i18n:n,t:a}=h(["orders"])', 'orders t from a call'],
    ['the ns option', 'a(`x.title`,{ns:`dashboard`})', 'dashboard ns option'],
    ['the ns option as a list', "t('x', { ns: ['setup', 'orders'] })", 'orders ns option'],
    ['the ns option in JSON', '{"ns":"marketView","defaultNS":"translation"}', 'marketView ns option'],
    ['an i18next method', 'i.loadNamespaces(`orders`)', 'orders i18next method'],
    ['getFixedT', 'n.getFixedT(null,"dashboard")', 'dashboard i18next method'],
    ['a withCopy list, minified', 'a(()=>n(()=>import(`./x.js`),__vite__mapDeps([1,2])),[`settings`,`marketView`])', 'marketView namespace list'],
    ['a withCopy list in source', "withCopy(() => import('./Page'), ['setup', 'orders'])", 'orders namespace list'],
    ['a loader given a list', 'f([`dashboard`]).then(()=>!0)', 'dashboard namespace list'],
  ])('sees %s', (_, code, read) => {
    expect(reads(code)).toContain(read);
  });

  it.each([
    ['a query key', 'orders:{all:[`orders`],lists:()=>[...K.orders.all,`list`]}'],
    ['a list of setting groups', 'Xs=[`chat`,`tools`,`autonomy`,`dashboard`,`layout`]'],
    ['a call given the word', 'e(`plugins:detail.viewOrders`)]},`orders`);x.has("dashboard");g.push(`/orders`)'],
    ['a list the word is one of', 'useQuery(["orders",id]);f(a,[`dashboard`,`news`])'],
    ['a field of that name', '{section:`orders`,paths:[`/orders`],gate:`orders`}'],
    ['a destructure from something else', 'let{data:a}=q(`orders`)'],
  ])('passes over %s', (_, code) => {
    expect(reads(code)).toEqual([]);
  });
});
