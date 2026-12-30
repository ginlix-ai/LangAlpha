/**
 * One file of a bot's memory as a person reads it. Rendered plainly (GFM, no
 * raw HTML), and with no pictures: a bot writes these from what it reads, and
 * opening settings should fetch nothing from elsewhere. A link to another of
 * its files opens that file's row; one to a file that is gone is plain text.
 */
import ReactMarkdown, { type Components } from 'react-markdown';
import remarkCjkFriendly from 'remark-cjk-friendly';
import remarkGfm from 'remark-gfm';
import { linkedKey } from './botMemoryFiles';

export function BotMemoryText({ from, text, there, onOpenFile }: {
  /** The file the text is, which its links are read from. */
  from: string;
  text: string;
  there: ReadonlySet<string>;
  onOpenFile: (key: string) => void;
}) {
  const components: Components = {
    a: ({ href, children }) => {
      const key = linkedKey(from, href);
      if (key && there.has(key)) return <button type="button" onClick={() => onOpenFile(key)}>{children}</button>;
      if (!href || !/^(?:https?|mailto):/i.test(href)) return <>{children}</>;
      return <a href={href} target="_blank" rel="noopener noreferrer">{children}</a>;
    },
    img: ({ alt }) => <>{alt}</>,
  };
  return (
    <div className="bot-memory-text">
      <ReactMarkdown remarkPlugins={[remarkGfm, remarkCjkFriendly]} components={components}>{text}</ReactMarkdown>
    </div>
  );
}
