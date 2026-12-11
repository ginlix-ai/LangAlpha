import React, { useEffect, useRef, useState } from 'react';
import { useParams, useNavigate } from 'react-router';
import { ArrowLeft, ExternalLink } from 'lucide-react';
import { Loader } from '@/components/ui/loader';
import { TickerLabel } from '@/components/TickerLogo';
import { buttonSlot, doorSlot } from '@/components/ui/button-class';
import { useScrollMemory } from '@/lib/scrollMemory';
import { getNewsArticle } from '../Dashboard/utils/api';
import { useLocale } from '@/hooks/useLocale';
import { formatTimestamp } from '@/lib/format';
import { tickerImpactRows, type NewsSentiment } from '../Dashboard/utils/tickerImpact';
import './NewsDetailPage.css';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { webHref } from '@/lib/webHref';
import { usePageTabTitle } from '@/components/PageTabs/usePageTabTitle';

interface ArticleSource {
  name?: string;
  favicon_url?: string;
}

// TODO: type properly once backend API schema is formalized
interface NewsArticle {
  title: string;
  published_at?: string;
  author?: string;
  source?: ArticleSource;
  tickers?: string[];
  image_url?: string;
  description?: string;
  sentiments?: NewsSentiment[];
  article_url?: string;
}

/* Three exit paths render three different roots, and none of them is a bar the
   window could be dragged by, so the titlebar is donated here instead of in each
   one. Outside the article's own padding on purpose: it keeps the strip flush
   with the top of the column and out of the column gap below it.

   The article is long and this route brought no scroll port of its own, so it
   was `.app-main` doing the scrolling -- with the strip inside it. That is the
   third shape App.css warns about: the titlebar rides the content out of view
   and stops working the moment the user scrolls. Give the page the column that
   Settings and Plugins have, strip above and a scroll port below it. */
function NewsDetailPage() {
  const { id } = useParams<{ id: string }>();
  const portRef = useRef<HTMLDivElement>(null);
  // Owned here rather than left to the shell, now that the scrolling is. What
  // `App.tsx` remembers is `.app-main`, which on this route no longer moves.
  //
  // The slowest caller the hook has, and the one that decided its shape: the
  // article arrives from a fetch inside `NewsArticleView`, so the port is empty
  // for as long as that takes and there is nothing to scroll until it lands.
  useScrollMemory(portRef, `page:news:${id ?? ''}`);

  return (
    <div className="h-full flex flex-col">
      <div className="chrome-drag-strip" aria-hidden="true" />
      <div ref={portRef} className="flex-1 min-h-0 overflow-y-auto">
        {/* Keyed so one story's title never names the next one's tab. */}
        <NewsArticleView key={id} />
      </div>
    </div>
  );
}

/**
 * The article's column in every state, loading and failed too, so the hidden
 * sidebar's toggle (SidebarReveal) is there before the article is. The row
 * collapses while it holds nothing.
 */
function ArticleColumn({ back, children }: { back?: React.ReactNode; children: React.ReactNode }) {
  return (
    <div className="flex flex-col gap-6 p-6 max-w-4xl mx-auto" style={{ color: 'var(--color-text-primary)', paddingTop: 'calc(var(--page-top) - 3px)' }}>
      <div className="flex items-center gap-3 self-start empty:hidden">
        <SidebarReveal />
        {back}
      </div>
      {children}
    </div>
  );
}

function NewsArticleView() {
  const { id } = useParams<{ id: string }>();
  const navigate = useNavigate();
  const locale = useLocale();
  const [article, setArticle] = useState<NewsArticle | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(false);
  // The tab is named for the story, as a browser's is for its page.
  usePageTabTitle(article?.title);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError(false);
    getNewsArticle(id!)
      .then((data) => { if (!cancelled) setArticle(data as unknown as NewsArticle); })
      .catch(() => { if (!cancelled) setError(true); })
      .finally(() => { if (!cancelled) setLoading(false); });
    return () => { cancelled = true; };
  }, [id]);

  const handleBack = () => navigate('/dashboard');

  if (loading) {
    return (
      <ArticleColumn>
        <div className="flex flex-col items-center justify-center gap-4 p-8" style={{ color: 'var(--color-text-secondary)' }}>
          <span aria-hidden="true" className="shrink-0">
            <Loader size={24} className="text-current" />
          </span>
          <p>Loading article...</p>
        </div>
      </ArticleColumn>
    );
  }

  if (error || !article) {
    return (
      <ArticleColumn>
        <div className="flex flex-col items-center justify-center gap-4 p-8" style={{ color: 'var(--color-text-secondary)' }}>
          <p>Article not found.</p>
          <button
            onClick={handleBack}
            className="flex items-center gap-2 px-4 py-2 rounded-md cursor-pointer transition-colors"
            style={{ backgroundColor: 'var(--color-bg-card)', color: 'var(--color-text-primary)', border: '1px solid var(--color-border-default)' }}
          >
            <ArrowLeft className="w-4 h-4" />
            Back to Dashboard
          </button>
        </div>
      </ArticleColumn>
    );
  }

  const { rows, scored } = tickerImpactRows(article.sentiments, article.tickers);

  return (
    <ArticleColumn
      back={
        <button
          onClick={handleBack}
          {...doorSlot('outline')}
          className="news-page-back flex items-center gap-2 rounded-md border border-(--color-border-default) bg-(--color-bg-card) px-3 py-1.5 cursor-pointer transition-colors"
          style={{ color: 'var(--color-text-primary)' }}
        >
          <ArrowLeft className="w-4 h-4" />
          <span className="text-sm">Back</span>
        </button>
      }
    >

      {/* Title & metadata */}
      <div className="flex flex-col gap-3">
        <h1 className="news-page-title text-2xl font-bold" style={{ lineHeight: '1.3' }}>
          {article.title}
        </h1>
        <div className="flex items-center gap-3 flex-wrap">
          {article.published_at && (
            <span className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
              {formatTimestamp(article.published_at, locale)}
            </span>
          )}
          {article.author && (
            <span className="text-xs" style={{ color: 'var(--color-text-secondary)' }}>
              By {article.author}
            </span>
          )}
          {article.source?.name && (
            <span
              className="news-page-tag open-style:control-voice inline-flex items-center gap-1.5 text-xs px-2 py-0.5 rounded-[var(--cs-radius-pill,calc(var(--radius)_-_2px))] font-medium"
              data-bracket="tag"
              style={{ color: 'var(--color-text-primary)' }}
            >
              {article.source.favicon_url && (
                <img
                  src={article.source.favicon_url}
                  alt=""
                  className="w-3.5 h-3.5"
                  onError={(e) => { (e.target as HTMLImageElement).style.display = 'none'; }}
                />
              )}
              {article.source.name}
            </span>
          )}
        </div>

        {/* Tickers */}
        {article.tickers && article.tickers.length > 0 && (
          <div className="flex items-center gap-1.5 flex-wrap">
            {article.tickers.map((ticker) => (
              <span
                key={ticker}
                className="news-page-tag open-style:control-voice text-xs px-2 py-0.5 rounded-full font-mono font-medium"
                data-bracket="tag"
                style={{ color: 'var(--color-accent-primary)' }}
              >
                <TickerLabel symbol={ticker} className="[--ticker-logo-size:1em]" />
              </span>
            ))}
          </div>
        )}
      </div>

      {/* Image */}
      {article.image_url && (
        <div className="rounded-md overflow-hidden" style={{ border: '1px solid var(--color-border-default)' }}>
          <img
            src={article.image_url}
            alt=""
            className="w-full"
            style={{ maxHeight: '400px', objectFit: 'cover' }}
            onError={(e) => { (e.target as HTMLImageElement).style.display = 'none'; }}
          />
        </div>
      )}

      {/* Description */}
      {article.description && (
        <div className="news-page-body p-4">
          <p className="text-sm leading-relaxed" style={{ color: 'var(--color-text-secondary)', lineHeight: '1.7' }}>
            {article.description}
          </p>
        </div>
      )}

      {/* Sentiments */}
      {article.sentiments && article.sentiments.length > 0 && (
        <div className="news-page-section flex flex-col gap-3">
          <h3 className="news-page-section-title open-style:label-voice text-sm font-semibold">
            {scored ? 'AI Sentiment (news vendor estimate)' : 'Sentiment Analysis'}
          </h3>
          <div className="news-page-rows flex flex-col gap-2">
            {rows.map((s, i) => (
              <div key={i} className="news-page-row flex items-start gap-3 text-xs p-2.5">
                <span
                  className="news-page-tag open-style:control-voice shrink-0 font-mono font-medium px-1.5 py-0.5 rounded-[var(--cs-radius-pill,0.25rem)]"
                  data-bracket="tag"
                  style={{ color: 'var(--color-accent-primary)' }}
                >
                  <TickerLabel symbol={s.ticker} className="[--ticker-logo-size:1em]" />
                </span>
                {s.sentiment ? (
                  <span
                    className="news-page-tag open-style:control-voice shrink-0 font-medium px-1.5 py-0.5 rounded-[var(--cs-radius-pill,0.25rem)]"
                    data-bracket="tag"
                    style={{
                      color: s.sentiment === 'positive' ? 'var(--color-profit)' : s.sentiment === 'negative' ? 'var(--color-loss)' : 'var(--color-text-secondary)',
                    }}
                  >
                    {s.sentiment}
                  </span>
                ) : (
                  <span className="shrink-0 px-1.5 py-0.5" style={{ color: 'var(--color-text-secondary)' }}>Unscored</span>
                )}
                {s.note && (
                  <span className="news-page-reason" style={{ color: 'var(--color-text-secondary)' }}>{s.note}</span>
                )}
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Read Full Article */}
      {webHref(article.article_url) && (
        <div className="news-page-foot rule-t">
          <a
            href={webHref(article.article_url)}
            target="_blank"
            rel="noopener noreferrer"
            {...buttonSlot()}
            className="news-page-read inline-flex items-center gap-2 rounded-md px-4 py-2 text-sm font-medium transition-opacity hover:opacity-90"
            style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
          >
            Read Full Article
            <ExternalLink className="w-4 h-4" />
          </a>
        </div>
      )}
    </ArticleColumn>
  );
}

export default NewsDetailPage;
