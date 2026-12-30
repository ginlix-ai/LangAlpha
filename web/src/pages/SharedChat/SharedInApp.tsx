import React from 'react';
import { useQuery } from '@tanstack/react-query';
import { Navigate, useLocation, useParams } from 'react-router';
import { apiErrorStatus } from '@/api/errors';
import { linkOpensQuery } from '@/api/linkOpens';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { placeHref, sharedLinkPlace } from '@/lib/sharedLinks';
import { ShareInAppContext } from './shareInApp';
import SharePage, { Loading } from './SharePage';
import ShareUnavailable from './ShareUnavailable';
import './SharePage.css';

function Opened({ code }: { code: string }) {
  const within = useLocation();
  const opens = useQuery(linkOpensQuery(code));
  const { data: features, isPending } = useFeatures();
  if (opens.data) {
    const place = sharedLinkPlace(code, opens.data, isFeatureEnabled(features, 'drive'));
    if (place) return <Navigate to={placeHref(place, within)} replace />;
    // A file may yet open in the Drive, once it is known whether they have one.
    return opens.data.kind === 'file' && isPending ? <Loading /> : <SharePage />;
  }
  if (!opens.isError) return <Loading />;
  return apiErrorStatus(opens.error) === 404
    ? <ShareUnavailable />
    : <ShareUnavailable variant="failed" onRetry={() => void opens.refetch()} />;
}

/**
 * `/shared/<code>`: a share link opened in the app. What the person reaches
 * themselves opens where it lives, to work on; any other file opens in their
 * Drive, beside the files shared with them; a chat, an app, or a file for
 * someone with no Drive is the page the link shows, beside the sidebar.
 */
export default function SharedInApp(): React.ReactElement {
  const { shareToken = '' } = useParams();
  return (
    <ShareInAppContext value={true}>
      <div className="share-in-app">
        <Opened key={shareToken} code={shareToken} />
      </div>
    </ShareInAppContext>
  );
}
