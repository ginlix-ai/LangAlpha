/**
 * Bot characters: the look a bot stores (`bot.settings.avatar`), the helpers
 * that make one, and the drawing. The studio that edits a look is
 * `./BotStudio` (imported from there, so its copy and controls stay out of
 * the chunks that only draw a bot); a bot's avatar as the app shows it, photo
 * or character, still or live, is `BotAvatar` in
 * `pages/ChatAgent/components/bots/`.
 */
export * from './look';
export { lookFromWords } from './lookFromWords';
export { BotCharacter, COMPACT_MAX, type BotCharacterProps } from './BotCharacter';
export { HUE_FILL } from './palette';
