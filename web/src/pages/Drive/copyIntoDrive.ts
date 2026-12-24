import { driveErrorType } from '@/api/drive';
import { cancelDriveUpload } from '@/api/driveUploads';
import { besidePath, joinDrivePath } from './drivePaths';
import { sendToDrive, type DriveSendEvents } from './driveUpload';

/** Names tried beside a taken one before the copy gives up, as many as the server's own moves try. */
const NAMES = 100;

/**
 * Sends `file` into `folder` as a new file, never over one, and resolves with
 * the path it took: each try asks the server that its path be free, and a
 * name a file or folder has moves on to `name (2).ext`, then `(3)`. Nothing
 * resumes or cancels a copy, so an upload a failed try left open is cancelled
 * here. `signal` stops it, between tries too, since each try is a new
 * request and would go out as whoever is signed in by then.
 */
export async function copyIntoDrive(
  space: string,
  folder: string,
  file: File,
  events: Pick<DriveSendEvents, 'onProgress' | 'onVerifying'>,
  signal: AbortSignal,
): Promise<string> {
  const first = joinDrivePath(folder, file.name);
  for (let n = 1; ; n++) {
    signal.throwIfAborted();
    const path = besidePath(first, n);
    // Set from a callback, so read through an object the narrowing leaves alone.
    const open: { id: string | null } = { id: null };
    try {
      await sendToDrive(space, path, file, {
        ...events,
        onBusy: () => {},
        onOpen: (id) => { open.id = id; },
        uploadId: null,
        signal,
        ifNoneMatch: true,
      });
      return path;
    } catch (err) {
      if (open.id) void cancelDriveUpload(space, open.id).catch(() => {});
      // A folder of that name is refused as `is_folder`, whatever the save asked.
      const refused = driveErrorType(err);
      if (n === NAMES || (refused !== 'exists' && refused !== 'is_folder')) throw err;
    }
  }
}
