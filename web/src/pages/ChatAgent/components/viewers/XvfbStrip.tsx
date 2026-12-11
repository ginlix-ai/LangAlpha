import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Monitor, X } from 'lucide-react';
import type { XvfbInstaller } from '../../utils/api/sandbox';
import { xvfbInstallCommand } from './xvfbInstall';

const COPIED_MS = 1500;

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
  const command = xvfbInstallCommand(installer);
  const copy = () => {
    if (!command) return;
    void navigator.clipboard?.writeText(command).then(() => {
      setCopied(true);
      if (timer.current) clearTimeout(timer.current);
      timer.current = setTimeout(() => setCopied(false), COPIED_MS);
    }, () => {});
  };
  const dismiss = t('filePanel:browser.xvfbDismiss', 'Dismiss');
  return (
    <div className="browser-viewer-strip" role="status">
      <Monitor className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
      {command ? (
        <>
          <span
            className="min-w-0 truncate"
            title={t('filePanel:browser.xvfbWhy', "This machine's browser runs headless without it, and moves onto Xvfb at its next start.")}
          >
            {t('filePanel:browser.xvfbNote', 'Install Xvfb for Google sign-in and smooth video:')}
          </span>
          <code className="browser-viewer-strip-command">{command}</code>
          <button type="button" className="browser-viewer-strip-action tap-target" onClick={copy}>
            {copied ? t('filePanel:browser.xvfbCopied', 'Copied') : t('filePanel:browser.xvfbCopy', 'Copy')}
          </button>
        </>
      ) : (
        <span
          className="min-w-0 truncate"
          title={t('filePanel:browser.xvfbWhy', "This machine's browser runs headless without it, and moves onto Xvfb at its next start.")}
        >
          {t('filePanel:browser.xvfbOther', 'Install Xvfb on this machine for Google sign-in and smooth video.')}
        </span>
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
