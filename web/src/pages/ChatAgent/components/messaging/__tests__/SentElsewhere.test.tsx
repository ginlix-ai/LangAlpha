/**
 * What a bot sent elsewhere, in its own chat: the message itself under a
 * caption naming where it went. A send that never went, and any view that is
 * not the bot's own chat, keep the pill.
 */
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { fireEvent, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { DEFAULT_TRANSCRIPT_DISPLAY, TranscriptDisplayContext } from '@/lib/transcriptDisplay';
import { ThreadPostNote } from '../../threadPosts/ThreadPostNote';
import { MessageDeliveryCard } from '../MessageDeliveryCard';

const openThread = vi.hoisted(() => vi.fn());
vi.mock('../../../hooks/useOpenLinkedThread', () => ({ useOpenLinkedThread: () => openThread }));

const POST = {
  type: 'thread_post', thread_id: 't-1', thread_title: 'Memory desk', workspace_name: 'Semis coverage',
};
const ARGS = { text: 'HBM is **sold out** through next year.' };
const delivery = (extra: Record<string, unknown> = {}) => ({
  type: 'message_delivery', status: 'sent', code: null, address: 'feishu', platform: 'feishu',
  current: false, duplicate: false, message: 'Delivered.', files: [], ...extra,
});

function show(card: React.ReactElement, bot = true) {
  const value = { ...DEFAULT_TRANSCRIPT_DISPLAY, bot: bot ? { sendsMessages: true, name: 'Kit' } : null };
  return render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } })}>
      <TranscriptDisplayContext.Provider value={value}>{card}</TranscriptDisplayContext.Provider>
    </QueryClientProvider>,
  );
}

describe('a message a bot sent elsewhere', () => {
  beforeEach(() => openThread.mockClear());

  it('draws a group chat post in full, under a caption that opens the group chat', () => {
    show(<ThreadPostNote artifact={POST} toolArgs={ARGS} />);
    expect(screen.getByTestId('sent-elsewhere')).toHaveTextContent('HBM is sold out through next year.');
    fireEvent.click(screen.getByRole('button', { name: 'Sent to Semis coverage, Memory desk' }));
    expect(openThread).toHaveBeenCalledWith('t-1');
  });

  it('draws the files a group chat post carried under its words', () => {
    const files = [{ file_id: 'f-1', name: 'capacity.xlsx', mime_type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', size: 2048 }];
    show(<ThreadPostNote artifact={{ ...POST, post_id: 'p-1', files }} toolArgs={ARGS} />);
    expect(screen.getByTestId('sent-elsewhere')).toHaveTextContent('HBM is sold out through next year.');
    expect(screen.getByRole('button', { name: 'Open capacity.xlsx' })).toBeInTheDocument();
  });

  it('names the files of a post of files alone where the record lists none, with no empty bubble', () => {
    show(<ThreadPostNote artifact={POST} toolArgs={{ text: '', files: ['results/capacity.xlsx', 'deck.pdf'] }} />);
    expect(screen.getByTestId('sent-file-names')).toHaveTextContent('capacity.xlsx');
    expect(screen.getByTestId('sent-file-names')).toHaveTextContent('deck.pdf');
    // The caption and the names, nothing between them.
    expect(screen.getByTestId('sent-elsewhere').children).toHaveLength(2);
  });

  it('draws a chat app send in full, under a caption that opens its detail', () => {
    const onClick = vi.fn();
    show(<MessageDeliveryCard artifact={delivery()} toolArgs={ARGS} onClick={onClick} />);
    expect(screen.getByTestId('sent-elsewhere')).toHaveTextContent('HBM is sold out through next year.');
    fireEvent.click(screen.getByRole('button', { name: /Sent to Feishu/ }));
    expect(onClick).toHaveBeenCalledTimes(1);
  });

  it.each([['partial', 'Partly sent'], ['unknown', 'Unknown']])('says so in the caption of a %s send', (status, word) => {
    show(<MessageDeliveryCard artifact={delivery({ status })} toolArgs={ARGS} />);
    expect(screen.getByTestId('sent-elsewhere')).toHaveTextContent(word);
  });

  it('counts the files that went with it', () => {
    const files = [{ path: 'a.png', status: 'sent', reason: null }, { path: 'b.png', status: 'failed', reason: null }];
    show(<MessageDeliveryCard artifact={delivery({ status: 'partial', files })} toolArgs={ARGS} />);
    expect(screen.getByTestId('sent-files')).toHaveTextContent('1/2');
  });

  it('keeps the pill for a send that never went', () => {
    show(<MessageDeliveryCard artifact={delivery({ status: 'failed' })} toolArgs={ARGS} />);
    expect(screen.queryByTestId('sent-elsewhere')).toBeNull();
    expect(screen.getByTestId('delivery-status-failed')).toHaveTextContent('Not sent');
  });

  it('keeps the pills in any other view of the conversation', () => {
    show(<><ThreadPostNote artifact={POST} toolArgs={ARGS} /><MessageDeliveryCard artifact={delivery()} toolArgs={ARGS} /></>, false);
    expect(screen.queryByTestId('sent-elsewhere')).toBeNull();
    expect(screen.getByTestId('thread-post-note')).toHaveTextContent('Posted to Memory desk');
    expect(screen.getByTestId('delivery-status-sent')).toBeInTheDocument();
  });
});
