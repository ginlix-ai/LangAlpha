import type { ComputerSsh } from '@/types/computers';

/**
 * A Mac the desktop app's Remote control pairs. The helper also answers for
 * Linux, paired by hand, which is an ordinary SSH machine to every surface
 * that names or draws one. Mirrors the server's `is_mac_under_remote_control`.
 */
export function underRemoteControl(ssh: Pick<ComputerSsh, 'helper' | 'os'> | null | undefined): boolean {
  return !!ssh?.helper && ssh.os === 'Darwin';
}
