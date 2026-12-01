// The base lazy imports whose chunk reads a pack's namespaces: each spreads its
// constant into its `withCopy` list, and the packs plugin defines it as what the
// selected packs' `locales/copy.json` add there, an empty list when none does.
// The plugin reads this file for the names, so every one declared is defined.
declare const __PACK_COPY_AUTOMATIONS__: readonly string[];
declare const __PACK_COPY_CHAT__: readonly string[];
declare const __PACK_COPY_HTML_VIEWER__: readonly string[];
declare const __PACK_COPY_INTRO_DASHBOARD__: readonly string[];
declare const __PACK_COPY_INTRO_MARKET__: readonly string[];
declare const __PACK_COPY_INTRO_THREAD_CHART__: readonly string[];
declare const __PACK_COPY_MENUBAR__: readonly string[];
declare const __PACK_COPY_PALETTE__: readonly string[];
declare const __PACK_COPY_SETTINGS__: readonly string[];
declare const __PACK_COPY_SHARE_PAGE__: readonly string[];
declare const __PACK_COPY_SHARED_CHAT__: readonly string[];
declare const __PACK_COPY_THREAD_GALLERY__: readonly string[];
declare const __PACK_COPY_WELCOME__: readonly string[];
