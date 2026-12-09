import { screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { DriveUploadFailed } from '@/api/driveUploads';
import { formatBytes } from '@/lib/format';
import { renderWithProviders } from '@/test/utils';
import type { DriveUsage } from '@/types/drive';
import { UploadTray } from '../components/UploadTray';
import type { UploadItem } from '../driveUploadStore';

const GB = 1024 ** 3;
const usageOf = (over: Partial<DriveUsage>): DriveUsage => ({
  bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1000, max_file_bytes: GB, ...over,
});
// Figures far apart, so the line names one space's room and not the other's.
const team = usageOf({ bytes: GB, pool_bytes: 7 * GB, max_bytes: 10 * GB });
const personal = usageOf({ bytes: GB / 2, max_bytes: GB });

describe('UploadTray: an upload refused for room, with no room in the refusal', () => {
  it('names the room of the space it was sent to, not the one in view', () => {
    const failed = {
      id: 1, space: 'sp-team', name: 'big.csv', path: 'big.csv', total: 0, handle: null, replacesUnkept: false,
      uploadId: null, remembered: null, status: 'failed', file: null,
      failure: { error: new DriveUploadFailed('over_quota', '') },
    } as UploadItem;
    const usage = vi.fn((space: string) => (space === 'sp-team' ? team : space === 'personal' ? personal : null));
    renderWithProviders(
      <UploadTray items={[failed]} usage={usage} onCancel={vi.fn()} onRetry={vi.fn()} onResume={vi.fn()} onDiscard={vi.fn()} onDismiss={vi.fn()} />,
    );

    expect(usage).toHaveBeenCalledWith('sp-team');
    const row = screen.getByText('big.csv').closest('li');
    expect(row).toHaveTextContent(`only ${formatBytes(3 * GB, 'en-US')} of the ${formatBytes(10 * GB, 'en-US')}`);
    expect(row).not.toHaveTextContent(formatBytes(GB / 2, 'en-US'));
  });
});
