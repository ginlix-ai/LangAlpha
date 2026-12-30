import { createParser, type EventSourceMessage } from 'eventsource-parser';

export type SseFrame = EventSourceMessage;

const DATA = 'data:';

/**
 * Reads an event stream, fed as it arrives, into its frames. Synchronous, so a
 * frame is handled in the turn it was read, before anything that would tear its
 * owner down.
 *
 * A frame is finished by the blank line after it. A connection can end or be
 * closed just before that line, though, and some frames are never sent again,
 * so `take` gives the frame its data line already completed. That suits only a
 * server that writes one data line to a frame and puts it last, as ours does.
 *
 * A line ends at its newline. The parser would also end one at a carriage
 * return, before the newline a proxy sends with it, so those are dropped: JSON
 * holds none.
 */
export function sseReader() {
  const decoder = new TextDecoder();
  let batch: SseFrame[] | null = null;
  const parser = createParser({
    onEvent: (frame) => { (batch ??= []).push(frame); },
    onComment: () => { batch ??= []; },
  });
  // How the last line begins, and whether it has ended.
  let start = '';
  let ended = true;
  const feed = (text: string) => {
    batch = null;
    if (!text) return null;
    parser.feed(text);
    const endsLine = text.endsWith('\n');
    const body = endsLine ? text.slice(0, -1) : text;
    const from = body.lastIndexOf('\n') + 1;
    if (ended || from > 0) start = '';
    start += body.slice(from, from + DATA.length - start.length);
    ended = endsLine;
    return batch;
  };
  return {
    /**
     * The frames this chunk finished: an empty list when all it finished was a
     * keepalive, and null when it finished nothing, since part of a frame is
     * not proof that everything before it was heard.
     */
    read: (chunk: Uint8Array): SseFrame[] | null => feed(decoder.decode(chunk, { stream: true }).replaceAll('\r', '')),
    /** The frame still open, once its data line is complete. Its own blank line then finishes nothing. */
    take: (): SseFrame[] | null => (ended && start === DATA ? feed('\n') : null),
    /** The server closed the stream, so the line it was in is complete. */
    end: (): void => { if (!ended) feed('\n'); },
  };
}

/** A chat stream's frame as its handlers take it: the JSON with the frame's event and id on it. */
export function sseEvent(frame: SseFrame): Record<string, unknown> {
  const event = JSON.parse(frame.data) as Record<string, unknown>;
  if (frame.event) event.event = frame.event;
  if (frame.id !== undefined) event._eventId = parseInt(frame.id, 10) || frame.id;
  return event;
}
