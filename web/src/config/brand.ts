/**
 * The product's name as a person reads it. A variant built on this app names
 * itself with `VITE_BRAND_NAME`; copy reaches it as `{{brand}}`, which
 * `src/i18n.ts` fills in for every string. Identifiers keep their own spelling
 * whatever the name is (`langalpha://` links, storage and cookie keys, the
 * `la:` bridge), since stored data and other programs depend on them.
 */
export const BRAND_NAME: string = import.meta.env.VITE_BRAND_NAME || 'LangAlpha';
