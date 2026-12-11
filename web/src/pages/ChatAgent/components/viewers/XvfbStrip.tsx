import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Monitor, X } from 'lucide-react';
import { copyText } from '@/lib/clipboard';
import type { XvfbInstaller } from '../../utils/api/sandbox';

const COPIED_MS = 1500;

/** The one command that installs Xvfb for each package manager a machine may
 *  have. Shown as it is typed, so it is not translated; `other` has none. */
const XVFB_INSTALL_COMMANDS: Record<XvfbInstaller, string | null> = {
  apt: 'sudo apt install xvfb',
  dnf: 'sudo dnf install xorg-x11-server-Xvfb',
  yum: 'sudo yum install xorg-x11-server-Xvfb',
  zypper: 'sudo zypper install xorg-x11-server-Xvfb',
  pacman: 'sudo pacman -S xorg-server-xvfb',
  apk: 'sudo apk add xvfb',
  other: null,
};

/**
 * On a Linux machine the person brought, the browser runs headless without
 * Xvfb: Google refuses its sign-in and the page streams as slower JPEG. Only the
 * person can install it (it needs root), so the strip shows the command; the
 * browser moves onto Xvfb at its next start with nothing to click.
 */
export function XvfbStrip({ installer, onDismiss }: { installer: XvfbInstaller; onDismiss: () => void }) {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => { if (timer.current) clearTimeout(timer.current); }, []);
  const command = XVFB_INSTALL_COMMANDS[installer];
  const copy = () => {
    if (!command) return;
    // Refused, the command stays selectable whole on its own (`user-select: all`).
    copyText(command).then(() => {
      setCopied(true);
      if (timer.current) clearTimeout(timer.current);
      timer.current = setTimeout(() => setCopied(false), COPIED_MS);
    }, () => {});
  };
  const dismiss = t('filePanel:browser.xvfbDismiss', 'Dismiss');
  return (
    <div className="browser-viewer-strip" role="status">
      <Monitor className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
      <span
        className="min-w-0 truncate"
        title={t('filePanel:browser.xvfbWhy', "This machine's browser runs headless without it, and moves onto Xvfb at its next start.")}
      >
        {command
          ? t('filePanel:browser.xvfbNote', 'Install Xvfb for Google sign-in and smooth video:')
          : t('filePanel:browser.xvfbOther', 'Install Xvfb on this machine for Google sign-in and smooth video.')}
      </span>
      {command && (
        <>
          <code className="browser-viewer-strip-command">{command}</code>
          <button type="button" className="browser-viewer-strip-action tap-target" onClick={copy}>
            {copied ? t('common.copied', 'Copied') : t('common.copy', 'Copy')}
          </button>
        </>
      )}
      <button
        type="button"
        className="browser-viewer-strip-close tap-target"
        title={dismiss}
        aria-label={dismiss}
        onClick={onDismiss}
      >
        <X className="h-3.5 w-3.5" aria-hidden="true" />
      </button>
    </div>
  );
}
