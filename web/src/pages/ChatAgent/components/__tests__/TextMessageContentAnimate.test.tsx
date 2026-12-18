/**
 * `animate={false}` draws what has arrived at once while the text still
 * streams: a caller revealing the words its own way (a bot's whole message,
 * which fades in) gets no typewriter holding its last word back.
 */
import { describe, expect, it } from 'vitest';
import { render } from '@testing-library/react';
import TextMessageContent from '../TextMessageContent';

const TEXT = 'The quarter closed with data center revenue up sharply on demand';

describe('TextMessageContent animate', () => {
  it('shows every word of a streaming text when animation is off', () => {
    const { container } = render(<TextMessageContent content={TEXT} isStreaming animate={false} />);
    expect(container.textContent).toContain('on demand');
  });

  it('holds the trailing words back while streaming by default', () => {
    const { container } = render(<TextMessageContent content={TEXT} isStreaming />);
    expect(container.textContent).not.toContain('on demand');
  });
});
