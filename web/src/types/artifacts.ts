/**
 * A workspace file's record: one per file, one `/a/<code>`, its published
 * versions and the owner's comments on the live file. Every path here is
 * workspace-relative.
 * `types/api.ts` re-exports them all.
 */
import type { StoredBotLook } from '@/types/bots';

/** Who cut a version: the owner's Publish or Update, the end of a turn for a file kept updated, or the snapshot of a link shared before versions. */
export type ArtifactVersionOrigin = 'owner' | 'keep_updated' | 'legacy';

/** One published version: an immutable copy of the file and the files it reads. */
export interface ArtifactVersion {
  seq: number;
  /** The artifact's path when the version was cut. */
  entry_path: string;
  origin: ArtifactVersionOrigin;
  /** The entry document's `<title>` when cut. */
  title: string | null;
  /** The owner's note on Publish or Update. */
  label: string | null;
  byte_len: number;
  published_at: string;
}

/**
 * What a record holds comments on: a workspace file; a market chart, which
 * has no file, is never shared and is keyed by its chart id; or a file in the
 * owner's Drive, keyed by its entry id under the owner's Home, so a rename or
 * a move keeps its comments. A `drive_link` is a Drive file's shared link and
 * its versions: the space's rather than a workspace's, with no comments, and
 * apart from the `drive` record that holds one person's.
 */
export type ArtifactKind = 'file' | 'chart' | 'drive' | 'drive_link';

/** The kinds a workspace's records are looked up by, and comments are kept on. */
export type TargetKind = Exclude<ArtifactKind, 'drive_link'>;

/**
 * A record's target as a lookup names it: a file by its workspace path, a
 * chart by its id, `SYMBOL:timeframe`, the key its chart layers use, or a
 * Drive file by its entry id.
 */
export interface ArtifactTarget {
  kind: TargetKind;
  path: string;
}

/** A file's record, as its owner reads it: 404 when it is not theirs. */
export interface Artifact {
  artifact_id: string;
  code: string;
  /** App-relative, `/a/<code>`. */
  url: string;
  /** Null for a Drive file's link, which is its space's. */
  workspace_id: string | null;
  /** Read as a file where an older server sends none (`kindOf`). */
  kind: ArtifactKind;
  /** Workspace-relative, canonical; a chart's id for a chart; for a Drive file's link, where the file is in its space. */
  path: string;
  name: string;
  /** Whether visitors can open the link; they see the latest version. */
  shared: boolean;
  shared_at: string | null;
  /** Moves on every share and unshare. Absent from an older server. */
  revision?: number;
  keep_updated: boolean;
  /** Kept for the owner (their dashboard): versions cut without sharing. Absent from an older server. */
  kept?: boolean;
  /** The newest version, what the owner's views open; 0 until the first. */
  latest_seq: number;
  /** The version visitors see, which a kept page's newer copies leave behind; 0 when none is shared. Absent from an older server, where it is the latest. */
  shared_seq?: number;
  /** Where its comments go until unbound. */
  bound_thread_id: string | null;
  open_comments: number;
  /** Every comment on it, resolved ones too. Absent from an older server. */
  comment_count?: number;
  /** Comments holding an agent message the owner has not read (comments, not messages). */
  unread: number;
  created_at: string;
  /**
   * A link shared before versions whose files are past the caps: visitors get a
   * 404 until the owner publishes (with the files under the version caps).
   */
  legacy_refused?: 'too_many_files' | 'too_many_bytes' | null;
  /** Who the link opens to. Absent from an older server, where it is anyone. */
  audience?: FileAudience;
  /** The audiences the owner may choose now. Absent from an older server. */
  audiences?: ShareAudience[];
  /** The team it opens to, with `team`; the name null where the reader is not in it. */
  team_id?: string | null;
  team_name?: string | null;
  /** The teams the reader may open it to. Absent from an older server. */
  teams?: AudienceTeam[];
  /** A Drive file's link: the file it shares. */
  drive?: { space_id: string; space: string; entry_id: string } | null;
}

/** A team of the reader's organization, as an audience. */
export interface AudienceTeam {
  id: string;
  name: string;
}

/**
 * Who a link opens to: anyone with it, or only members of the owner's
 * organization, who sign in to open it.
 */
export type ShareAudience = 'public' | 'organization';

/** A file's link can also open to the members of one team alone. */
export type FileAudience = ShareAudience | 'team';

/** A choice of who a file's link opens to, as its route takes it. */
export type AudienceChoice = { audience: ShareAudience } | { audience: 'team'; team_id: string };

/** `GET /workspaces/{id}/artifacts?path=`: null for a file never recorded. */
export interface ArtifactLookup {
  artifact: Artifact | null;
}

/** A thread a comment could go to. */
export interface ArtifactThread {
  thread_id: string;
  title: string | null;
  workspace_id: string;
  /** The owner's, not archived, and in the artifact's workspace or the owner's Home. */
  usable: boolean;
  /** A Chief of Staff thread, in the owner's Home. */
  home: boolean;
}

/**
 * Which rule picked the default: bound thread, the bot that handed off the
 * work the file came from, the thread beside the panel, the creator, the chat
 * that last worked on a Drive file, or a new thread.
 */
export type ArtifactDestinationRule = 'bound' | 'bot' | 'beside' | 'creator' | 'worked' | 'new';

/** A thread as an answer names it for a file already there: the web can write one itself (`putBinding`). */
export type AnsweredThread = Pick<ArtifactThread, 'thread_id' | 'title' | 'usable'>;

export interface ArtifactDefaultDestination {
  rule: ArtifactDestinationRule;
  /** Null with rule `new`. */
  thread: AnsweredThread | null;
  /** Where a new thread would be made. */
  workspace_id: string;
}

/** One of the viewer's bots that can take the comments. Binding the file to `thread_id`, its own conversation, assigns it. */
export interface DestinationBot {
  bot_id: string;
  name: string;
  handle: string;
  avatar: StoredBotLook;
  thread_id: string;
  /** `file` for the bot that made it, `work` for the one that handed off the work it came from. */
  made?: 'file' | 'work' | null;
}

/** Where a comment goes unless the owner picks another thread, and the candidates for the "To:" menu. */
export interface ArtifactDestinations {
  default: ArtifactDefaultDestination;
  /** Where comments go once the file is unbound. Absent from an older server, as `bots` is. */
  automatic?: ArtifactDefaultDestination;
  /**
   * The viewer's bots that can take the comments, in the order menus list
   * them: the one that made it, the one beside, then the latest active.
   * Empty while they have none.
   */
  bots?: DestinationBot[];
  bound: AnsweredThread | null;
  beside: ArtifactThread | null;
  creator: ArtifactThread | null;
  /**
   * A Drive file's: the chat that last worked on it, by a comment sent there
   * or the agent's latest save. Null when unknown; absent on other kinds.
   */
  worked?: ArtifactThread | null;
  /**
   * The Home a new Chief of Staff chat may take the comment in: the owner's,
   * for a file they own. Null for a chart and in a shared workspace; absent
   * from an older server.
   */
  home_workspace_id?: string | null;
}

export interface ArtifactDrift {
  added: string[];
  removed: string[];
  changed: string[];
}

/** Why a file goes with a publish: the entry itself, or what it links, styles, reads or runs. */
export type ShareFileReason = 'entry' | 'page' | 'link' | 'style' | 'markdown' | 'script' | 'loaded';

export interface ShareFileEntry {
  path: string;
  /** Null only for a left-out file nothing could probe: one the stored copy never keeps, while its computer is stopped. */
  size: number | null;
  reason: ShareFileReason;
  /** The owner may leave it out: a link, a guess, a load only an earlier report named. */
  optional: boolean;
}

/** The live file against the latest version: what the crumb's "changed since" and the Publish dialog read. */
export interface ArtifactStatus {
  latest_seq: number;
  /** The entry as served now, secrets redacted; equals a version file's `sha256` when unchanged. Null `over_cap`, when nothing was read. */
  live_sha256: string | null;
  /** The page's code as this list was read; a publish sends it back, refused as `files_changed` once it moved. Null `over_cap`. */
  page_sha256: string | null;
  /** What a publish now would carry, the entry first. */
  files: ShareFileEntry[];
  /** What the owner left out and the page still names, to offer back. */
  left_out: ShareFileEntry[];
  total_size: number;
  /** Null before the first publish. */
  changed: boolean | null;
  drift: ArtifactDrift | null;
  /** The cap the list crossed, which a publish refuses until enough is left out; `files` then stops at the file that crossed it. */
  over_cap?: { code: 'too_many_files' | 'too_many_bytes'; limit: number } | null;
  /** What the files load from the site root, as written, which no view of them serves; never on the list. */
  root_refs?: string[];
  /** Another published link with Keep updated on includes a file in this check. */
  shared_on_other_auto_link?: boolean;
}

/** The link as the asker was shown it. A server that finds it otherwise (stopped, or opened to others, by someone else) answers 409 `sharing_changed`. */
export type LinkShown = AudienceChoice & { revision: number };

export interface PublishArtifactRequest {
  /** The paths the owner reviewed (`ArtifactStatus.files`); a mismatch is 409 `files_changed`. */
  files: string[];
  label?: string | null;
  /** Left out, the setting is kept; a new share starts with it off. */
  keep_updated?: boolean;
  /** What the live page reported loading, the same report the list was read with. */
  loaded: readonly string[];
  /** What earlier documents of the page loaded in this tab (`PageLoads.earlier`). */
  earlier: readonly string[];
  /** `ArtifactStatus.page_sha256` of the list reviewed. */
  page_sha256?: string;
  shown?: LinkShown;
}

export interface PublishArtifactResponse {
  artifact: Artifact;
  /** The version cut, or the latest when nothing changed. */
  version: ArtifactVersion;
  /** False when the files equal the latest version's. */
  cut: boolean;
}

/**
 * Where the owner's viewer frames a published version from (read only).
 * The frame URL is `base + 'v/' + seq + '/' + <entry path>`.
 */
export interface ArtifactGrant {
  /** Absolute on the artifact's own origin when `isolated`, else a path relative to the API base. */
  base: string;
  expires_in: number;
  /** Whether the version has an origin of its own, and so storage that lasts. */
  isolated: boolean;
}

/** One element of an area, named as an element anchor names it, or a Markdown block as a block anchor names it. */
export interface ArtifactCommentAreaElement {
  /** A block's source lines, "7" or "14-15". */
  lines?: string;
  path?: string;
  label?: string;
  quote?: string;
}

/** A range of a sheet's cells, "D3:D6", and the values it showed. */
export interface ArtifactCommentCellRange {
  range: string;
  values?: string;
}

/**
 * A box drawn on an image or a PDF page, as fractions of it from its
 * top-left; a click is a box of no size, a point. `picture` is the image of
 * the box written for the agent as the comment was sent.
 */
export interface ArtifactCommentRegionBox {
  /** The PDF page it is on; absent on an image. */
  page?: number;
  x: number;
  y: number;
  w: number;
  h: number;
  /** The words the page holds inside it, where it is a block picked on a PDF page: a paragraph, a table, a chart's labels. */
  quote?: string;
  picture?: string;
}

/** A box's picture sent with a new comment on a Drive file, which has no workspace folder to keep one in: `box` counts the anchor's boxes from 0. */
export interface CommentPicture {
  box: number;
  /** The PNG or JPEG, base64. */
  data: string;
}

/**
 * A time on a chart as its layers write it: `YYYY-MM-DD`, or
 * `YYYY-MM-DDTHH:MM[:SS]` on an intraday chart, the exchange's wall clock
 * with no zone.
 */
export type ChartTime = string;

/** A span of a chart's bars and prices, and the picture of it written for the agent as the comment was sent. */
export interface ChartRegionMark {
  type: 'region';
  start: ChartTime;
  end: ChartTime;
  low: number;
  high: number;
  picture?: string;
}

/** A click on an empty part of the chart: the bar's time and the price under the pointer. */
export interface ChartPointMark {
  type: 'point';
  time: ChartTime;
  price: number;
}

/**
 * What a layer is made of, as its element keys name each kind. Declared here,
 * not in the chart scene, so the page bridge can type against this file alone.
 */
export type ChartElementKind = 'series' | 'level' | 'alert' | 'marker' | 'regime' | 'drawing';

/**
 * A shape a layer the agent drew holds, found again by the layer's id, then
 * its own id, then its name, then its place in its kind's list. `time` and
 * `price` are where the user clicked it.
 */
export interface ChartElementMark {
  type: 'element';
  layer: string;
  layer_title: string;
  element_kind: ChartElementKind;
  /** A drawing's type (`segment`, `box`, ...). */
  element_type?: string;
  element_id?: string;
  /** Its label or title, as the chart shows it. */
  element_name?: string;
  index: number;
  time: ChartTime;
  price: number;
}

export type ChartMark = ChartRegionMark | ChartPointMark | ChartElementMark;

/** A part as its anchor lists it: an area's element, a range of cells, a box, or a mark on a chart. */
export type PartEntry = ArtifactCommentAreaElement | ArtifactCommentCellRange | ArtifactCommentRegionBox | ChartMark;

/** Where on an anchored element, or area, the pin sits, as fractions of its box. */
export interface AnchorPoint {
  x: number;
  y: number;
}

/** The fields an element, text or named anchor may carry; an area's are not among them. */
interface SpotAnchorFields {
  /** A CSS path from the nearest ancestor with an id. */
  path?: string;
  label?: string;
  /** The selected words, or the element's text as it showed. */
  quote?: string;
  prefix?: string;
  suffix?: string;
  detail?: string;
  point?: AnchorPoint;
}

interface TextAnchorFields extends SpotAnchorFields {
  kind: 'text';
  /** The source lines they are on, in a Markdown or code file. */
  lines?: string;
  /** The page they are on, in a PDF. */
  page?: number;
  /**
   * Where they sat on that page, as fractions of it: words that read the same
   * as others there, and have the same words around, are found again by it.
   */
  rect?: { x: number; y: number; w: number; h: number };
}

interface BlockAnchorFields {
  kind: 'block';
  /** Its source lines, "7" or "14-15". */
  lines: string;
  /** The nearest heading above it, or a table row's first cell. */
  label?: string;
  quote?: string;
  point?: AnchorPoint;
}

interface CellsAnchorFields {
  kind: 'cells';
  /** Absent for a CSV. */
  sheet?: string;
  ranges: ArtifactCommentCellRange[];
  point?: AnchorPoint;
}

interface RegionAnchorFields {
  kind: 'region';
  /** In the order they were picked, all on pages or none. */
  boxes: ArtifactCommentRegionBox[];
  point?: AnchorPoint;
}

/** Each mark says where it sits on the chart, so a chart's comment has no pin point. */
interface ChartAnchorFields {
  kind: 'chart';
  /** In the order they were picked: up to 64. */
  marks: ChartMark[];
}

interface AreaAnchorFields {
  kind: 'area';
  /** Its elements in document order: a drag's first 8, or every part picked one by one (up to 64). */
  elements: ArtifactCommentAreaElement[];
  /** How many elements it holds in all. */
  count: number;
  /** Names its parts. */
  label?: string;
  point?: AnchorPoint;
  /** Where it sat, as fractions of the document's scroll size. */
  rect?: { x: number; y: number; w: number; h: number };
}

type AnchorKey = Exclude<
  | keyof TextAnchorFields | keyof BlockAnchorFields | keyof CellsAnchorFields | keyof AreaAnchorFields | keyof RegionAnchorFields
  | keyof ChartAnchorFields,
  'kind'
>;

/** A kind's own fields, every other kind's as `never`: any field reads off the union without narrowing it first. */
type Only<T> = T & { [K in Exclude<AnchorKey, keyof T>]?: never };

/** A clicked element, found again by its path or its text. */
export type ElementAnchor = Only<SpotAnchorFields & { kind: 'element' }>;

/** Selected words, found again by them and the words around them. */
export type TextAnchor = Only<TextAnchorFields>;

/** A Markdown block, or a run of a code file's lines, found again by its text, its lines telling apart blocks that read the same. */
export type BlockAnchor = Only<BlockAnchorFields>;

/** Cells of a sheet, by their ranges. */
export type CellsAnchor = Only<CellsAnchorFields>;

/** Boxes, or points, on an image or a PDF's pages. */
export type RegionAnchor = Only<RegionAnchorFields>;

/** Regions, points and the agent's shapes on a chart. */
export type ChartAnchor = Only<ChartAnchorFields>;

/** A spot the file names itself. */
export type NamedAnchor = Only<SpotAnchorFields & { kind: 'named' }>;

/** An area dragged around several elements. */
export type AreaAnchor = Only<AreaAnchorFields>;

/**
 * What the owner pinned a comment to on the live file, read off it so it can
 * be found again after the file changes. The comment's `path` names the file,
 * or the chart a `chart` anchor is on.
 */
export type ArtifactCommentAnchor = BaseCommentAnchor | ChartAnchor;

/** The anchors base's own viewers pin a comment by; a pack's viewer brings its own (a chart's marks). */
export type BaseCommentAnchor = ElementAnchor | TextAnchor | NamedAnchor | AreaAnchor | BlockAnchor | CellsAnchor | RegionAnchor;

export interface ArtifactCommentMessage {
  message_id: string;
  /** The message's place in its comment's thread; what a read cursor counts. */
  seq: number;
  author: 'user' | 'agent';
  body: string;
  /** When a send carried an owner's message; null while none has. */
  sent_at: string | null;
  request_key: string | null;
  /** An owner's message: the thread it was sent to. An agent's: the thread it answered from. */
  thread_id: string | null;
  created_at: string;
  /** In a shared workspace, the member who wrote a person's message and their
   *  name; absent elsewhere, where every such message is the owner's. */
  written_by?: string;
  written_by_name?: string | null;
}

/**
 * `note` is never sent and has no thread; `queued` waits for its thread's next
 * send; `sent` means everything the owner wrote in it has reached the agent.
 */
export type ArtifactCommentDelivery = 'note' | 'queued' | 'sent';

export interface ArtifactComment {
  comment_id: string;
  artifact_id: string;
  /** The pin's number on the file, never reused. */
  number: number;
  /** Read as a file where an older server sends none (`kindOf`). */
  kind: TargetKind;
  /** The file's path when the comment was made; a chart's id for a chart. */
  path: string;
  /** The live file's hash when made; compare with `ArtifactStatus.live_sha256`. Null on a chart. */
  file_sha256: string | null;
  /** The document's title when made; null on a chart. */
  title: string | null;
  anchor: ArtifactCommentAnchor;
  status: 'open' | 'resolved';
  delivery: ArtifactCommentDelivery;
  /** Queued: the thread it waits for. Sent: the thread it last went to. Null for a note, or once that thread is deleted. */
  thread_id: string | null;
  thread_title: string | null;
  thread_archived: boolean;
  /** In a shared workspace, its thread is another member's private one: not
   *  named, and nothing the viewer sends carries the comment. */
  thread_hidden?: boolean;
  created_at: string;
  updated_at: string;
  resolved_at: string | null;
  messages: ArtifactCommentMessage[];
  /** The `seq` of the newest message the owner has seen; 0 for none. */
  read_through: number;
  /** The agent's messages past `read_through`. */
  unread: number;
}

/** A comment waiting for a thread's next send, on any artifact. */
export interface QueuedArtifactComment extends ArtifactComment {
  workspace_id: string;
  /** A Drive file's entry id, whose `path` is then its Drive path now. */
  entry_id?: string | null;
}

/** `GET /artifacts/{id}/destination-threads`: one chat a comment could go to, as the picker lists it. */
export interface DestinationThread {
  thread_id: string;
  title: string | null;
  workspace_id: string;
  workspace_name: string | null;
  /** A Chief of Staff chat, in the owner's Home. */
  home: boolean;
  updated_at: string | null;
}

export interface CreateArtifactCommentRequest {
  anchor: ArtifactCommentAnchor;
  body: string;
  delivery: 'note' | 'queued';
  /** Required to queue (409 `destination_required` without it). */
  thread_id?: string;
  /** `ArtifactStatus.live_sha256` as the view loaded it. */
  file_sha256?: string;
  /** The document's title as the bridge read it. */
  title?: string;
  /** Pictures of the anchor's boxes, on a Drive file only. */
  pictures?: CommentPicture[];
}

export interface AddArtifactCommentMessageRequest {
  body: string;
  /** Left out, the comment keeps waiting where it was, or becomes a note once everything before was sent. */
  delivery?: 'note' | 'queued';
  /** Where it waits when queued; defaults to the thread it already waits for. */
  thread_id?: string;
}

export interface UpdateArtifactCommentRequest {
  delivery?: 'note' | 'queued';
  /** Moves a queued comment to another thread's queue. */
  thread_id?: string;
  status?: 'open' | 'resolved';
}

/** Where the person reads when they send comments: the chat on screen, or not (panel expanded, phone overlay, `/a/`, another thread). */
export type ArtifactReading = 'chat' | 'file';

/** What a chat send adds to carry comments. */
export interface ArtifactCommentSendFields {
  /** Up to 50 distinct ids; needs `request_key`, and not on a HITL answer, edit or regenerate. */
  artifact_comment_ids?: string[];
  /** Required with `artifact_comment_ids`. */
  reading?: ArtifactReading;
}

/**
 * The comments a send carries, as the client keeps them for the request and
 * for a resend of it: which, and where the person read as they went
 * (`commentSendOf` in `artifactComments/artifactCommentSend`).
 */
export interface CommentSend {
  ids: string[];
  reading: ArtifactReading;
}

/** One comment as a sent message shows it in place of the rendered block. */
export interface ShownArtifactComment {
  comment_id: string;
  artifact_id: string;
  workspace_id: string;
  /** Read as a file where an older server sends none (`kindOf`). */
  kind: ArtifactKind;
  /** A file's workspace path; a chart's id; a Drive file's path in its Drive now. */
  path: string;
  /** A Drive file's entry id, which still finds it after a rename. */
  entry_id?: string | null;
  title: string | null;
  number: number;
  /** The words this send carried, clipped to 500. */
  text: string;
  follow_up: boolean;
  label: string | null;
  quote: string | null;
}

/** `artifact_comments` on a query row's metadata and on steer events. */
export interface ArtifactCommentsShown {
  /** What the person typed. */
  note: string;
  reading: ArtifactReading;
  comments: ShownArtifactComment[];
}

/** User-feed event: an artifact's comments changed. */
export interface ArtifactCommentEvent {
  v: 1;
  type: 'artifact_comment';
  artifact_id: string;
  workspace_id: string;
  kind: ArtifactKind;
  path: string;
  /** The destination of the changed comments, whose queue to read again. */
  thread_id: string | null;
  comment_ids: string[];
}

/** User-feed event: an artifact's record changed (publish, Update, keep updated, unshare, binding). */
export interface ArtifactRecordEvent {
  v: 1;
  type: 'artifact';
  artifact_id: string;
  workspace_id: string;
  kind: ArtifactKind;
  path: string;
  shared: boolean;
  latest_seq: number;
}

/** `/a/<code>` for the owner of a file link: the live file with comments. */
export interface SharedArtifactOwnerMetadata {
  kind: 'file';
  access: 'owner';
  artifact_id: string;
  workspace_id: string;
  name: string;
  path: string;
  shared: boolean;
  latest_seq: number;
  /** The owner's wsfiles grant prefix; frame `buildServeUrl(frame_base, path)` with `?inject=comments`. */
  frame_base: string;
  expires_in: number;
}

/** `/a/<code>` for anyone else: the latest version, read only. */
export interface SharedArtifactVisitorMetadata {
  kind: 'file';
  access: 'public';
  artifact_id: string;
  name: string;
  /** The version's entry path. */
  path: string;
  title: string | null;
  seq: number;
  /** Frame `frame_base + 'v/' + seq + '/' + <path>`, sandboxed as `ArtifactGrant`. */
  frame_base: string;
  isolated: boolean;
  expires_in: number;
  /** `organization` when the link opens to members only, and `frame_base`
   *  carries a grant bound to this viewer. Absent from an older server. */
  audience?: ShareAudience;
  /** A Drive file's: how many folders above its files the version leaves out, for a document's references from the Drive's top. */
  folders_dropped?: number;
  /** The Drive the viewer can open the file in, by its space's folder. */
  drive?: { space: string; path: string };
  /** The shared workspace the viewer is in and can open the file in. */
  workspace?: { id: string; path: string };
}

export type SharedArtifactMetadata = SharedArtifactOwnerMetadata | SharedArtifactVisitorMetadata;
