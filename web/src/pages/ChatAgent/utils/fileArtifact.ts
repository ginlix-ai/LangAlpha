import { parseAgentPath, workspaceScopedPath, type ComputerFolders } from './agentPaths';
import type { FileOperationArtifactPayload } from '@/types/api';

/**
 * The path a file-operation event should be classified by.
 *
 * `file_path` is workspace relative on the current wire. An older event carries
 * only the raw spelling, and one that names a machine root still classifies
 * because `classifyAgentPath` strips those roots itself; only the folder
 * qualifier is opaque to it, which is why the relative form comes first.
 */
export function fileArtifactPath(payload: Partial<FileOperationArtifactPayload> | undefined): string {
  if (!payload) return '';
  return payload.file_path || payload.sandbox_path || '';
}

/** Keep the leading slash of a custom computer root. A relative data/x
 * and an absolute /data/x are different files on a computer rooted at /data. */
export function writtenFilePath(payload: Partial<FileOperationArtifactPayload>, folders?: ComputerFolders | null) {
  const raw = payload.sandbox_path || payload.file_path;
  if (!raw) return '';
  const parts = parseAgentPath(raw, folders?.rootDir);
  return workspaceScopedPath(parts, folders?.dirName, folders?.previousDirNames, folders?.otherRoots);
}
