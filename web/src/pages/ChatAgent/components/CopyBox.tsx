import { useState } from 'react';
import { Check, Copy } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { copyText } from '@/lib/clipboard';

export function CopyBox({ text, label }: { text: string; label: string }) {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);
  const copy = async () => {
    try {
      await copyText(text);
      setCopied(true);
      setTimeout(() => setCopied(false), 1500);
    } catch {
      // Clipboard can be blocked; the text stays selectable in the box.
    }
  };
  return (
    <div
      role="group"
      aria-label={label}
      className="flex items-start gap-2 rounded-md border p-2"
      style={{ borderColor: 'var(--color-border-muted)', backgroundColor: 'var(--color-bg-input)' }}
    >
      <code
        className="min-w-0 flex-1 select-all break-all font-mono text-xs"
        style={{ color: 'var(--color-text-primary)' }}
      >
        {text}
      </code>
      <Button type="button" variant="ghost" size="sm" className="shrink-0 gap-1.5" onClick={copy} aria-label={t('computer.ssh.copyLabel', 'Copy {{what}}', { what: label })}>
        {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
        {copied ? t('common.copied', 'Copied') : t('common.copy', 'Copy')}
      </Button>
      <span role="status" aria-live="polite" className="sr-only">{copied ? t('common.copied', 'Copied') : ''}</span>
    </div>
  );
}
