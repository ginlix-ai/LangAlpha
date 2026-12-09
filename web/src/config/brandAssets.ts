/**
 * The product's logos, from the folder `VITE_BRAND_ASSETS` names (src/assets/img
 * when it names none; `scripts/vite-plugins/brand.ts`). Every logo the app draws
 * comes from here, so a build for another product swaps the folder, not the
 * components. Named for the ink, not the theme: `logo.svg` is drawn in white
 * for a dark ground, `logo-dark.svg` in near-black for a light one.
 */
export { default as logoOnDark } from '@brand-assets/logo.svg';
export { default as logoOnLight } from '@brand-assets/logo-dark.svg';

/** The mark's outline in `logo.svg`'s own box, which the loading animation and the sign-in page draw (`LogoMarkSvg`). */
export { default as logoMark } from '@brand-assets/logo.svg?mark';

/** The mark's outline in the favicon's box, without its tile, drawn inline in the color around it. */
export { default as inlineMark } from '@brand-assets/logo-favicon.svg?mark';
