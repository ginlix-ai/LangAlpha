import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { ShieldCheck } from 'lucide-react';
import { Button } from '@/components/ui/button';
import type { AccessItem } from './accessItems';
import { PaidLimitSelect } from './PaidLimitSelect';
import { DEFAULT_PAID_LIMIT, paidLimitGrant, scopeLabelKey } from './protocol';

/**
 * How long Allow stays off once the bar, or what it asks for, appears: the
 * frame picks that moment, so it could slide the bar under a click the user
 * already meant for the page.
 */
const ARM_MS = 600;

interface ConsentBarProps {
  /** How the bar names the frame: a running app, or a page. */
  subject: 'app' | 'page';
  /** What the frame declared that is the user's to allow and is not allowed yet. */
  pending: AccessItem[];
  /** On screen; a bar in a layer out of sight never arms. */
  visible: boolean;
  /** What was allowed, as it is kept. */
  onAllow: (grants: string[]) => void;
  onDismiss: () => void;
}

/** The one line above a frame that asks the user for what the frame may not read unasked. */
export function ConsentBar({ subject, pending, visible, onAllow, onDismiss }: ConsentBarProps): React.ReactElement {
  const { t } = useTranslation();
  // Armed per showing: the bar on screen asking for this set.
  const showing = visible ? pending.flatMap((item) => item.grants).join(',') : '';
  const [arm, setArm] = useState({ showing: '', ready: false });
  if (arm.showing !== showing) setArm({ showing, ready: false });
  useEffect(() => {
    if (!showing) return;
    const timer = setTimeout(() => setArm({ showing, ready: true }), ARM_MS);
    return () => clearTimeout(timer);
  }, [showing]);
  const armed = arm.showing === showing && arm.ready;
  const page = subject === 'page';
  const [limit, setLimit] = useState(DEFAULT_PAID_LIMIT);
  const paid = pending.find((item) => item.kind === 'paid');
  const reads = pending.flatMap((item) =>
    item.kind === 'scope' ? [t(scopeLabelKey(item.scope))] : item.kind === 'connector' ? [t('appBridge.connector', { name: item.label })] : []);
  // A tool nothing says only reads is asked for by its own name.
  const named = new Map<string, string[]>();
  for (const item of pending) if (item.kind === 'tool') named.set(item.label, [...(named.get(item.label) ?? []), item.tool]);
  const sentences = [
    ...(reads.length ? [t(page ? 'appBridge.asksPage' : 'appBridge.asksApp', { scopes: reads.join(t('appBridge.and')) })] : []),
    ...[...named].map(([name, tools], i) => {
      const first = i === 0 && !reads.length;
      const key = !first ? 'appBridge.asksAlsoTool' : page ? 'appBridge.asksPageTool' : 'appBridge.asksAppTool';
      return t(key, { name, tools: tools.join(t('appBridge.and')) });
    }),
    ...(paid
      ? [t(reads.length || named.size ? 'appBridge.asksAlsoPaid' : page ? 'appBridge.asksPagePaid' : 'appBridge.asksAppPaid', { names: paid.labels.join(t('appBridge.and')) })]
      : []),
  ];

  return (
    <div
      className="flex shrink-0 flex-wrap items-center justify-end gap-2 border-b px-3 py-1.5 text-xs"
      style={{ borderColor: 'var(--color-border-muted)', backgroundColor: 'var(--color-bg-surface)', color: 'var(--color-text-secondary)' }}
      role="region"
      aria-label={t('appBridge.accessLabel')}
    >
      <ShieldCheck className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-icon-muted)' }} />
      <span className="min-w-48 flex-1">{sentences.join('')}</span>
      {paid && <PaidLimitSelect value={limit} onChange={setLimit} />}
      <span className="flex shrink-0 items-center gap-2">
        <Button variant="ghost" size="xs" onClick={onDismiss}>
          {t('appBridge.notNow')}
        </Button>
        <Button variant="outline" size="xs" disabled={!armed} onClick={() => onAllow([...pending.flatMap((item) => item.grants), ...(paid ? [paidLimitGrant(limit)] : [])])}>
          {t('appBridge.allow')}
        </Button>
      </span>
    </div>
  );
}
