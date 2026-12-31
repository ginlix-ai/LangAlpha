import { useEffect, useState } from 'react';

import { clientOs } from './clientOs';

interface UserAgentData {
  getHighEntropyValues?(hints: string[]): Promise<{ platformVersion?: string }>;
}

/** Chromium numbers Windows by its API contract: 13 and up is Windows 11. */
function windowsName(major: number): string {
  if (major >= 13) return 'Windows 11';
  return major > 0 ? 'Windows 10' : 'Windows';
}

/**
 * The system this page runs on and its version ("macOS 15.4", "Windows 11"),
 * worded as a connected computer's is. Safari and Firefox tell no version, so
 * there it is the name alone, as it is until the version is read. Null on
 * anything but a Mac or a Windows PC.
 */
export function useClientSystem(): string | null {
  const os = clientOs();
  const [version, setVersion] = useState<string | null>(null);
  useEffect(() => {
    let live = true;
    const data = (navigator as Navigator & { userAgentData?: UserAgentData }).userAgentData;
    data?.getHighEntropyValues?.(['platformVersion']).then(
      (values) => { if (live) setVersion(values.platformVersion ?? null); },
      () => {},
    );
    return () => { live = false; };
  }, []);
  if (os === 'windows') return windowsName(Number.parseInt(version ?? '', 10));
  if (os === 'mac') return version ? `macOS ${version.split('.').slice(0, 2).join('.')}` : 'macOS';
  return null;
}
