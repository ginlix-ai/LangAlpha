import { useState, useRef, useEffect, useEffectEvent, useLayoutEffect } from 'react';
import { readLastShape, rememberShape } from '@/lib/lastShape';
import { useStorageUser } from '@/lib/userStorage';
import { fitKey, observeWidgetFit } from './widgetFit';
import { useTranslation } from 'react-i18next';
import { GripVertical, Settings, MoreVertical, X, Copy, Paperclip } from 'lucide-react';
import type { WidgetDefinition, WidgetInstance } from '../types';
import { getWidgetContextSnapshot, useHasWidgetContextExporter } from '@/lib/chatContext/contextSnapshot';
import { WidgetCardSlots } from './widgetCardSlots';
import { MARGIN_Y, ROW_HEIGHT } from './gridConstants';
import { ContextBus } from '@/lib/contextBus';
import { useToast } from '@/components/ui/use-toast';
import { cn } from '@/lib/utils';
import { useCardNarrow } from '@/pages/ChatAgent/components/charts/termContext';
// The chat's card stylesheets, so the dashboard's cards are the same cards and
// the Card style setting (data-card-style on <html>) restyles both alike.
import '@/pages/ChatAgent/components/charts/termCard.css';
import '@/pages/ChatAgent/components/charts/termCardStyles.css';
import './WidgetFrame.css';

interface WidgetFrameProps {
  definition: WidgetDefinition<unknown>;
  instance: WidgetInstance<unknown>;
  editMode: boolean;
  onRemove: (id: string) => void;
  onDuplicate: (id: string) => void;
  onOpenSettings: (id: string) => void;
  /** Saved grids already persist their fitted rows. */
  rememberSize?: 'grid' | 'stack';
  /** The grid rounds the frame's measured height up to whole rows. */
  onFitHeight?: (totalPx: number, transient: boolean) => void;
  children: React.ReactNode;
}

export function WidgetFrame({
  definition,
  instance,
  editMode,
  onRemove,
  onDuplicate,
  onOpenSettings,
  onFitHeight,
  rememberSize,
  children,
}: WidgetFrameProps) {
  const { t } = useTranslation();
  const { toast } = useToast();
  const [menuOpen, setMenuOpen] = useState(false);
  const menuRef = useRef<HTMLSpanElement>(null);
  const cardRef = useRef<HTMLElement>(null);
  const bodyRef = useRef<HTMLDivElement>(null);
  const innerRef = useRef<HTMLDivElement>(null);
  // The edge's sub and meta spans, which the widget fills through a portal.
  const [subSlot, setSubSlot] = useState<HTMLSpanElement | null>(null);
  const [metaSlot, setMetaSlot] = useState<HTMLSpanElement | null>(null);
  // A fit widget with a ceiling (a list that can run long) stops growing at
  // its tallest cell; past it the body scrolls instead of clipping. The grid
  // clamps the cell to the same height, and the phone stack, which sets no
  // height, takes it as the card's max-height.
  const fitMaxPx =
    definition.fitToContent && definition.maxSize
      ? definition.maxSize.h * ROW_HEIGHT + (definition.maxSize.h - 1) * MARGIN_Y
      : undefined;
  const [fitCapped, setFitCapped] = useState(false);
  const narrow = useCardNarrow();
  const bare = definition.frame === 'bare' && !editMode;
  const untitled = definition.frame === 'untitled' && !editMode;

  const exporterRegistered = useHasWidgetContextExporter(instance.id);
  // TradingView widgets render cross-origin iframes — neither pixels nor DOM
  // are reachable, so attach is permanently unavailable. We keep the paperclip
  // visible (parity with native widgets) but disable it and surface the reason
  // in the tooltip so users don't wonder why nothing happens.
  const attachUnsupportedReason =
    definition.source === 'tradingview'
      ? t('dashboard:widgets.frame.contextUnsupportedTradingView', {
          defaultValue:
            "Can't attach this — the content is managed by TradingView, so the agent can't access it.",
        })
      : null;
  const attachDisabled = attachUnsupportedReason !== null || !exporterRegistered;
  const attachTooltip =
    attachUnsupportedReason ??
    t('dashboard:widgets.frame.addToContextTitle', { defaultValue: 'Attach to chat' });

  const handleAddToContext = async (e: React.MouseEvent) => {
    e.stopPropagation();
    if (attachUnsupportedReason) return;
    const snapshot = await getWidgetContextSnapshot(instance.id);
    if (!snapshot) {
      toast({
        variant: 'destructive',
        title: t('dashboard:widgets.frame.contextUnavailable', { defaultValue: 'Widget not available' }),
        description: t('dashboard:widgets.frame.contextUnavailableHint', {
          defaultValue: 'This widget has not registered a context exporter yet.',
        }),
      });
      return;
    }
    ContextBus.attach(snapshot);
    toast({
      title: t('dashboard:widgets.frame.contextAttached', { defaultValue: 'Added to context' }),
      description: snapshot.label,
    });
  };

  // Read the latest onFitHeight through an effect event so the ResizeObserver
  // effect doesn't tear down / reconnect (and fire a synchronous report) on
  // every parent render. Parent passes an inline arrow (new identity each
  // render); as a dep, two fit-to-content widgets can ping-pong parent
  // re-renders.
  const reportFitHeight = useEffectEvent((totalPx: number, transient: boolean) => onFitHeight?.(totalPx, transient));

  useEffect(() => {
    if (!menuOpen) return;
    const handler = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        setMenuOpen(false);
      }
    };
    document.addEventListener('mousedown', handler);
    return () => document.removeEventListener('mousedown', handler);
  }, [menuOpen]);

  const user = useStorageUser();
  const sizeKey = !editMode && rememberSize ? fitKey(rememberSize, definition, instance) : null;
  // Seed the phone placeholder before paint. Later loads in this same card
  // use the most recent measurement, even if the storage key hasn't changed.
  useLayoutEffect(() => {
    const card = cardRef.current;
    if (!card || !user || rememberSize !== 'stack' || !sizeKey) return;
    const height = readLastShape(sizeKey);
    if (height) card.style.setProperty('--widget-loading-height', `${height}px`);
    return () => { card.style.removeProperty('--widget-loading-height'); };
  }, [user, rememberSize, sizeKey]);

  useEffect(() => {
    const inner = innerRef.current;
    const body = bodyRef.current;
    const card = cardRef.current;
    if (!definition.fitToContent || !inner || !body || !card) return;
    return observeWidgetFit(inner, body, card, (height, transient) => {
      if (user && sizeKey && !transient) {
        const visibleHeight = Math.min(height, fitMaxPx ?? height);
        rememberShape(sizeKey, visibleHeight);
        if (rememberSize === 'stack') card.style.setProperty('--widget-loading-height', `${visibleHeight}px`);
      }
      if (fitMaxPx !== undefined) setFitCapped(height > fitMaxPx);
      reportFitHeight(height, transient);
    });
  }, [definition, editMode, fitMaxPx, rememberSize, sizeKey, user]);

  const hasSettings = !!definition.settingsComponent;

  // In edit mode the whole frame is the drag handle: users can grab anywhere
  // on the card to rearrange, not just the grip. The action buttons carry
  // `widget-drag-cancel` so clicking them doesn't initiate a drag. RGL's 3px
  // drag threshold keeps clicks inside widget content working for the same
  // reason: a click under 3px of movement stays a click.
  //
  // The card is the chat's term card: its title set into the top edge (inside
  // it, in the Balanced style), the widget's sub and meta beside and opposite it.
  // The actions follow the title rather than the meta, so the paperclip that
  // a hover reveals takes room nothing else is using and the meta never moves.
  return (
    <div
      className={cn(
        'widget-frame',
        editMode && 'widget-frame--edit widget-drag-handle',
        definition.fitToContent && 'widget-frame--fit',
      )}
      data-widget-type={instance.type}
      data-fit-capped={fitCapped ? '' : undefined}
      style={fitMaxPx !== undefined ? ({
        '--widget-fit-max': `${fitMaxPx}px`,
      } as React.CSSProperties) : undefined}
    >
      <section
        ref={cardRef}
        className="term-card widget-card"
        data-size={narrow ? 'sm' : undefined}
        data-bare={bare ? '' : undefined}
        data-untitled={untitled ? '' : undefined}
      >
        <header className="term-card-head" data-keep="title">
          {editMode && (
            <span className="widget-card__grip" aria-label={t('dashboard:widgets.frame.drag')}>
              <GripVertical size={12} />
            </span>
          )}
          <h2 className="term-card-title">
            <span className="term-bracket" aria-hidden="true">[</span>
            <span className="term-card-title-text">{t(definition.cardTitleKey ?? definition.titleKey)}</span>
            <span className="term-bracket" aria-hidden="true">]</span>
          </h2>
          <span ref={setSubSlot} className="term-card-sub" />
          <span className="widget-card__actions widget-drag-cancel">
            {editMode && hasSettings && (
              <button
                type="button"
                className="widget-card__icon-btn"
                onClick={() => onOpenSettings(instance.id)}
                aria-label={t('dashboard:widgets.frame.settings')}
                title={t('dashboard:widgets.frame.settingsTitle')}
              >
                <Settings size={12} />
              </button>
            )}
            <button
              type="button"
              // Not in edit mode, where Settings and the menu sit 2px either side.
              className={cn('widget-card__icon-btn widget-card__attach', !editMode && 'widget-card__attach--view tap-target')}
              onClick={handleAddToContext}
              disabled={attachDisabled}
              aria-label={attachTooltip}
              title={attachTooltip}
            >
              <Paperclip size={12} />
            </button>
            {editMode && (
              <span className="widget-card__menu-wrap" ref={menuRef}>
                <button
                  type="button"
                  className="widget-card__icon-btn"
                  onClick={() => setMenuOpen((p) => !p)}
                  aria-label={t('dashboard:widgets.frame.menu')}
                >
                  <MoreVertical size={12} />
                </button>
                {menuOpen && (
                  <div className="widget-card__menu">
                    {!definition.singleton && (
                      <button
                        type="button"
                        className="widget-card__menu-item"
                        onClick={() => {
                          onDuplicate(instance.id);
                          setMenuOpen(false);
                        }}
                      >
                        <Copy size={12} /> {t('dashboard:widgets.frame.duplicate')}
                      </button>
                    )}
                    <button
                      type="button"
                      className="widget-card__menu-item widget-card__menu-item--danger"
                      onClick={() => {
                        onRemove(instance.id);
                        setMenuOpen(false);
                      }}
                    >
                      <X size={12} /> {t('dashboard:widgets.frame.remove')}
                    </button>
                  </div>
                )}
              </span>
            )}
          </span>
          <span ref={setMetaSlot} className="term-card-meta" />
        </header>
        <div ref={bodyRef} className="widget-card__body">
          <div ref={innerRef} className={definition.fitToContent ? undefined : 'h-full'}>
            <WidgetCardSlots sub={subSlot} meta={metaSlot}>
              {children}
            </WidgetCardSlots>
          </div>
        </div>
      </section>
    </div>
  );
}
