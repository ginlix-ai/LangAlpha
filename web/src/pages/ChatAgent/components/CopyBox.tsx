import { useState } from 'react';
import { Check, Copy, Eye, EyeOff } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { copyText } from '@/lib/clipboard';

export function CopyBox({ text, label, sensitive }: { text: string; label: string; sensitive?: boolean }) {
  const { t } = useTranslation();
  const [revealed, setRevealed] = useState(false);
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
      {sensitive && (
        <Button type="button" variant="ghost" size="sm" onClick={() => setRevealed(!revealed)}
          aria-label={t(revealed ? 'computer.ssh.hideLink' : 'computer.ssh.showLink')}>
          {revealed ? <EyeOff size={15} /> : <Eye size={15} />}
        </Button>
      )}
      <code
        className="min-w-0 flex-1 self-center select-all whitespace-pre-wrap [overflow-wrap:anywhere] font-mono text-xs"
        style={{ color: 'var(--color-text-primary)' }}
      >
        {sensitive && !revealed ? '••••••••••••' : text}
      </code>
      <Button type="button" variant="ghost" size="sm" className="shrink-0 gap-1.5" onClick={copy} aria-label={t('computer.ssh.copyLabel', 'Copy {{what}}', { what: label })}>
        {copied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
        {copied ? t('common.copied', 'Copied') : t('common.copy', 'Copy')}
      </Button>
      <span role="status" aria-live="polite" className="sr-only">{copied ? t('common.copied', 'Copied') : ''}</span>
    </div>
  );
}
