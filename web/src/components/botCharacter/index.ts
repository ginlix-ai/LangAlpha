/**
 * Bot characters: the look a bot stores (`bot.settings.avatar`), and the
 * helpers that make one. The drawing is `./BotCharacter` and the studio that
 * edits a look is `./BotStudio` (each imported from there, so the studio's
 * copy and controls stay out of the chunks that only draw a bot); a bot's
 * avatar as the app shows it, photo or character, still or live, is
 * `BotAvatar` in `pages/ChatAgent/components/bots/`.
 */
export * from './look';
