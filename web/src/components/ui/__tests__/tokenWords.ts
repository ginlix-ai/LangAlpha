/** What a draft reads as: its tokens' words, without the blank room and joiners that make them tokens. */
export const words = (draft: string) => draft.replace(/[\u2002\u2003\u2009\u2060]/g, '').replace(/\u00A0/g, ' ');
