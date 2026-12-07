import type { CommentAnchorsPart } from '@/packs/slots/commentAnchors';
import { chartAnchorFacets } from '../chartComments/chartAnchor';
import { chartCommentTarget } from '../chartComments/chartTarget';

const commentAnchors: CommentAnchorsPart = {
  targets: { chart: chartCommentTarget },
  anchors: { chart: chartAnchorFacets },
};

export default commentAnchors;
