import type { QueryMeta } from '@tanstack/react-query';
import type { SearchKind, SearchPreviewTarget } from '@/api/search';
import type { DriveMemoQuery } from '@/types/drive';
import type { ArtifactKind } from '@/types/artifacts';
import type { CommandOutputSource } from '@/types/commands';
import { targetKeyPart } from '@/lib/artifactKind';

/** Ends the key of a workspace page that leaves out the person's bots' work. */
const NO_BOT_WORK = 'no-bot-work';

/** Whether `key` is a workspace's first page of threads (`threads.page`),
 *  either copy: with the person's bots' work or without it. A gallery or a
 *  group chat list under the same prefix names its view in an object there. */
export function isWorkspaceThreadsPage(key: readonly unknown[]): boolean {
  return key[0] === 'threads' && key[1] === 'workspace' && typeof key[3] === 'number';
}

/**
 * Hierarchical query key factory for React Query, plus the query `meta`
 * contract that rides alongside it (see {@link CACHE_ONLY_META}).
 *
 * Each level builds on its parent to enable prefix-based invalidation:
 *   invalidateQueries({ queryKey: queryKeys.user.all })
 *     → invalidates me, preferences, apiKeys
 *   invalidateQueries({ queryKey: queryKeys.workspaces.lists() })
 *     → invalidates all workspace list queries (any page/sort)
 */
export const queryKeys = {
  user: {
    all:         ['user'],
    me:          () => [...queryKeys.user.all, 'me'],
    preferences: () => [...queryKeys.user.all, 'preferences'],
    // What a restart of the server would pause, asked as the update panel opens.
    runningWork: () => [...queryKeys.user.all, 'running-work'],
    apiKeys:     () => [...queryKeys.user.all, 'api-keys'],
    claudeCodeCustody: () => [...queryKeys.user.all, 'claude-code-custody'],
    // Its own entry, not part of preferences: the server keeps it apart so the
    // agent, which can write preferences, cannot raise it.
    tradingPermission: () => [...queryKeys.user.all, 'trading-permission'],
    onboarding: () => [...queryKeys.user.all, 'onboarding'],
  },
  models: {
    all: ['models'],
  },
  reports: {
    config: ['reports', 'config'],
  },
  features: {
    all:  ['features'],
    list: () => [...queryKeys.features.all, 'list'],
    /** What a read keyed under one flag is keyed by: toggling the flag rereads it. */
    of: (key: string) => [...queryKeys.features.all, key],
    /** Every Claude Code read: a token change can move any of them. */
    claudeCode: () => queryKeys.features.of('claude_code_runtime'),
    claudeCodeStatus: () => [...queryKeys.features.claudeCode(), 'status'],
    claudeCodeComputers: () => [...queryKeys.features.claudeCode(), 'computers'],
    claudeCodeSetup: () => [...queryKeys.features.claudeCode(), 'setup'],
    // Check now's mutations, each carrying its credential as variables.
    claudeCodePlanCheck: () => [...queryKeys.features.claudeCode(), 'plan-check'],
  },
  packs: {
    /** The packs the server runs, from the read that needs no sign-in. */
    public: () => ['packs', 'public'],
  },
  platform: {
    all:    ['platform'],
    models: () => [...queryKeys.platform.all, 'models'],
  },
  oauth: {
    all:    ['oauth'],
    /** One subscription's status, by its short name (`SubscriptionKey`). */
    status: (key: string) => [...queryKeys.oauth.all, key],
    /** Its plan's use, by the account signed in, so a reconnect to another one
     *  never shows the last one's. Under its status, which a reconnect refreshes. */
    usage: (key: string, accountId: string | null) => [...queryKeys.oauth.status(key), 'usage', accountId],
  },
  // What each connected key or subscription can run, read from the provider's
  // own list. `q` narrows a searched list (OpenRouter); '' is the whole list.
  providerModels: {
    all:       ['providerModels'],
    /** Every answer for one provider, searched or whole: a refresh replaces them all. */
    availableFor: (provider: string) => [...queryKeys.providerModels.all, 'available', provider],
    refresh: (provider: string) => [...queryKeys.providerModels.availableFor(provider), { refresh: true }],
    available: (provider: string, q = '') => [...queryKeys.providerModels.availableFor(provider), q],
    local:     (provider: string) => [...queryKeys.providerModels.all, 'local', provider],
    /** A custom endpoint not yet saved: what it lists for this key. */
    endpoint:  (format: string, baseUrl: string, apiKey: string) => [...queryKeys.providerModels.all, 'endpoint', format, baseUrl, apiKey],
  },
  // The person's bots (`/api/v1/bots`). Their handed-off threads are under
  // `threads.byBot`.
  bots: {
    all:  ['bots'],
    list: () => [...queryKeys.bots.all, 'list'],
    /** What a bot can be set to on this server (`/bots/options`). */
    options: () => [...queryKeys.bots.all, 'options'],
    /** A bot's saves, as a mutation key (`useUpdateBot`, `useUploadBotPhoto`). */
    save: (botId: string) => [...queryKeys.bots.all, 'save', botId],
  },
  // The workspace bots of the viewer's shared workspaces
  // (`/api/v1/workspace-bots`).
  workspaceBots: {
    all:    ['workspaceBots'],
    list:   () => [...queryKeys.workspaceBots.all, 'list'],
    /** A workspace bot's memory file. */
    memory: (botId: string) => [...queryKeys.workspaceBots.all, 'memory', botId],
    /** Every bot's calls feed, for an event that names no bot. */
    allCalls: () => [...queryKeys.workspaceBots.all, 'calls'],
    /** The calls to one bot the viewer may see. */
    calls:  (botId: string) => [...queryKeys.workspaceBots.allCalls(), botId],
    /** A workspace bot's saves, as a mutation key. */
    save:   (botId: string) => [...queryKeys.workspaceBots.all, 'save', botId],
  },
  // What a bot keeps for itself, a person's bot's or a workspace's. Not under
  // `bots` or `workspaceBots`: it goes along when the bot moves.
  botMemory: {
    all: ['botMemory'],
    one: (botId: string) => [...queryKeys.botMemory.all, botId],
  },
  // The thread a handle resolves to (`/threads/by-handle/{handle}`), by the
  // handle lowercased. Not under `threads`: a handle keeps naming its thread,
  // so the prefix invalidations a rename or an archive sends would only ask
  // again.
  threadHandles: {
    all: ['threadHandles'],
    one: (handle: string) => [...queryKeys.threadHandles.all, handle],
  },
  workspaces: {
    all:    ['workspaces'],
    lists:  () => [...queryKeys.workspaces.all, 'list'],
    list:   (params: Record<string, unknown>) => [...queryKeys.workspaces.lists(), params],
    details: () => [...queryKeys.workspaces.all, 'detail'],
    detail: (id: string) => [...queryKeys.workspaces.details(), id],
    home:   () => [...queryKeys.workspaces.all, 'home'],
    // Where Home lives, and the cloud computer its turns use while that
    // machine can't be reached, with what came back from it.
    homePlacement: () => [...queryKeys.workspaces.all, 'home', 'placement'],
    // Where each hand-back put the files Home's cloud turns wrote, for their cards.
    homeHandbacks: (since?: string) =>
      since === undefined
        ? [...queryKeys.workspaces.all, 'home', 'handbacks']
        : [...queryKeys.workspaces.all, 'home', 'handbacks', since],
    quota:  () => [...queryKeys.workspaces.all, 'quota'],
  },
  // A workspace's latest move to another computer, polled while it runs. Its
  // own root, not under `workspaces`: the read that sees a move end refreshes
  // every workspace query, which would cancel that read before it lands.
  workspaceMoves: {
    all:       ['workspaceMoves'],
    workspace: (wsId: string) => [...queryKeys.workspaceMoves.all, wsId],
  },
  // The signed prefix the owner's report iframes load under, one per workspace
  // because the grant covers the whole workspace and nothing narrower. Its own
  // root, not under `workspaces`: every workspace invalidation would re-mint
  // it, and a new prefix reloads every open report.
  fileGrants: {
    all:       ['fileGrants'],
    workspace: (wsId: string) => [...queryKeys.fileGrants.all, wsId],
    // Apart from `workspace`, so renewing the shared grant mints none of these.
    own:       (wsId: string, mount: number) => [...queryKeys.fileGrants.all, 'own', wsId, mount],
  },
  // A workspace file's record, its versions and comments. The `artifact_comment`
  // user event and a turn's end read the comments, the record (its `unread` and
  // `open_comments`) and the destination thread's queue again; the `artifact`
  // event reads the record, versions and status again. Never invalidate `all`
  // in one go: the grant sits under it, and a new grant reloads open frames.
  artifacts: {
    all:         ['artifacts'],
    // The record a file tab reads, by path, before it knows the id (null for a
    // file never recorded). Events carry workspace and path, so they reach it.
    allByPath:   ['artifacts', 'path'],
    // Every path read in a workspace: an event's path is canonical, while a
    // tab may have asked by another spelling of it.
    pathsIn:     (wsId: string) => [...queryKeys.artifacts.allByPath, wsId],
    // A target's record, among its workspace's reads so its events reach it:
    // a file by its path, any other kind by an object (`targetKeyPart`).
    byTarget:    (wsId: string, target: { kind: ArtifactKind; path: string }) =>
      [...queryKeys.artifacts.pathsIn(wsId), targetKeyPart(target)],
    // Every timeframe's record of one ticker, among the same reads, so a
    // comment written or read on any of them reads the counts again.
    chartsOf:    (wsId: string, symbol: string) => [...queryKeys.artifacts.pathsIn(wsId), { symbol }],
    // The owner's get-or-create of a target's record. Beside the reads by
    // path, not under them, so an event that reads those again never makes one.
    ensuredTarget: (wsId: string, target: { kind: ArtifactKind; path: string }) =>
      [...queryKeys.artifacts.all, 'ensured', wsId, targetKeyPart(target)],
    // A Drive file's link, by the file's entry id.
    allDriveLinks: ['artifacts', 'drive-link'],
    driveLink:   (entryId: string) => [...queryKeys.artifacts.allDriveLinks, entryId],
    allDetails:  ['artifacts', 'detail'],
    detail:      (artifactId: string) => [...queryKeys.artifacts.allDetails, artifactId],
    versions:    (artifactId: string) => [...queryKeys.artifacts.all, 'versions', artifactId],
    // Reads the computer, so it is fetched on demand (crumb, Publish dialog)
    // rather than on every record change.
    status:      (artifactId: string) => [...queryKeys.artifacts.all, 'status', artifactId],
    leftOut:     (artifactId: string) => [...queryKeys.artifacts.all, 'left-out', artifactId],
    // The answer under one report of what the page loaded, beneath `status`, so
    // anything that reads a file's status again reads this too.
    statusWith:  (artifactId: string, loaded: readonly string[], earlier: readonly string[]) =>
      [...queryKeys.artifacts.status(artifactId), loaded, earlier],
    // The owner's comment destination setting changes every file's answer.
    allDestinations: ['artifacts', 'destinations'],
    // A bind or unbind changes the answer for every thread beside.
    destinationsOf: (artifactId: string) => [...queryKeys.artifacts.allDestinations, artifactId],
    destinations: (artifactId: string, besideThreadId: string | null) =>
      [...queryKeys.artifacts.destinationsOf(artifactId), besideThreadId ?? ''],
    // The "Another chat…" search, beside the default's answer so a bind or an
    // archive that changes what is usable reads it again too.
    destinationThreads: (artifactId: string, q: string) =>
      [...queryKeys.artifacts.destinationsOf(artifactId), 'threads', q],
    destinationThread: (artifactId: string, threadId: string) =>
      [...queryKeys.artifacts.destinationsOf(artifactId), 'thread', threadId],
    grant:       (artifactId: string) => [...queryKeys.artifacts.all, 'grant', artifactId],
    allComments: ['artifacts', 'comments'],
    comments:    (artifactId: string) => [...queryKeys.artifacts.allComments, artifactId],
    allQueued:   ['artifacts', 'queued'],
    queued:      (threadId: string) => [...queryKeys.artifacts.allQueued, threadId],
  },
  // Stable `/a/<code>` links for files and apps, grouped by workspace. A stop
  // rewrites the cached entries holding that code under `links`, then re-reads
  // the workspace's shared list.
  shareLinks: {
    all:         ['shareLinks'],
    byWorkspace: (wsId: string) => [...queryKeys.shareLinks.all, wsId],
    links:       (wsId: string) => [...queryKeys.shareLinks.byWorkspace(wsId), 'link'],
    // `key` is the normalized entry path for a file, the port for an app.
    link:        (wsId: string, kind: string, key: string) => [...queryKeys.shareLinks.links(wsId), kind, key],
    shared:      (wsId: string) => [...queryKeys.shareLinks.byWorkspace(wsId), 'shared'],
    // One of the owner's links read by its code, where the workspace is not at hand.
    byCode:      (code: string) => [...queryKeys.shareLinks.all, 'code', code],
    // Where anyone's link opens for the person, and what it is.
    opens:       (code: string) => [...queryKeys.shareLinks.all, 'opens', code],
    // The files others shared with the person.
    withMe:      ['shareLinks', 'with-me'],
  },
  // What an `/s/` or `/a/` page resolves to. The visitor flag is part of the
  // question: the owner gets a different answer for the same code.
  share: {
    all:      ['share'],
    // Every answer for one code, whoever asked and at whatever page.
    metadataOf: (code: string) => [...queryKeys.share.all, 'metadata', code],
    metadata: (code: string, viewer: string | null, asVisitor: boolean, path: string | null) =>
      [...queryKeys.share.metadataOf(code), viewer, asVisitor, path],
  },
  // What a framed app read through the bridge, by its checked arguments;
  // shared by every app on the page. Quotes are the page's own quote rows.
  appBridge: {
    all:    ['appBridge'],
    method: (method: string, args: unknown) => [...queryKeys.appBridge.all, method, args],
    /** What the server says of the connector tools a page declared. */
    tools: (workspaceId: string, asked: readonly string[]) => [...queryKeys.appBridge.all, 'tools', workspaceId, asked],
    /** What a page's paid data cost in a day. */
    spend: (grantKey: string) => [...queryKeys.appBridge.all, 'spend', grantKey],
    /** One tool's answer, by its server and the connector that name stands for: two servers can be two accounts at one address. */
    tool: (workspaceId: string, server: string, connector: string | null, tool: string, args: unknown) =>
      [...queryKeys.appBridge.all, 'tool', workspaceId, server, connector, tool, args],
  },
  // One projection of a machine: the list. A detail entry would be a second
  // place for a status to disagree with itself, and every surface that shows a
  // machine already reads the list.
  computers: {
    all:   ['computers'],
    lists: () => [...queryKeys.computers.all, 'list'],
    // The per-folder breakdown is a separate, expensive reading (a `du` on
    // the machine), not a projection of the row, so it keys apart from it.
    storageAll: () => [...queryKeys.computers.all, 'storage'],
    storage: (computerId: string) => [...queryKeys.computers.storageAll(), computerId],
    // How a removal waiting on moves off the computer is going.
    removal: (computerId: string) => [...queryKeys.computers.all, 'removal', computerId],
    // How a move of the whole computer is going, and what one would need.
    moves: () => [...queryKeys.computers.all, 'move'],
    move: (computerId: string) => [...queryKeys.computers.moves(), computerId],
    moveNeeds: (computerId: string) => [...queryKeys.computers.all, 'move-needs', computerId],
    // What a new machine can run on, per user: the plan decides `allowed`.
    providers: () => [...queryKeys.computers.all, 'providers'],
    sshKey: () => [...queryKeys.computers.all, 'ssh-key'],
    // The browsers on a machine of the person's own, read from the machine.
    runtimeHealth: (id: string) => [...queryKeys.computers.all, 'runtime-health', id],
    workspaceStats: (id: string, workspace: string) => [...queryKeys.computers.all, 'stats', id, workspace],
    systemDependencies: (id: string) => [...queryKeys.computers.all, 'system-dependencies', id],
    runtimeDetails: (id: string) => [...queryKeys.computers.all, 'runtime-details', id],
    browserInstallation: (computerId: string) => [...queryKeys.computers.all, 'browser-installation', computerId],
    signinSources: (computerId: string) => [...queryKeys.computers.all, 'signin-sources', computerId],
    // The asks for a machine's diagnostics, a mutation key: their answers
    // stay for the session so the details show the last one again.
    diagnostics: (computerId: string) => [...queryKeys.computers.all, 'diagnostics', computerId],
  },
  // What a self-hosted server has been set up with; hosted servers have none.
  setup: {
    all:    ['setup'],
    status: () => [...queryKeys.setup.all, 'status'],
  },
  // A pairing is minted by a POST and then polled; the mint is cached so a
  // render never mints twice, and each token's status keys apart from it.
  // Not under `computers`: it is no machine yet, and refreshing the machines
  // must never mint a new command under the one the user is running.
  sshPairings: {
    all:    ['ssh-pairings'],
    // One per computer it reconnects, one for a new machine and one for this
    // PC, so none ever shows another's command or failure.
    mint:   (of: string) => [...queryKeys.sshPairings.all, 'mint', of],
    status: (token: string) => [...queryKeys.sshPairings.all, 'status', token],
  },
  // Read from the desktop shell, not the server: what this Mac's own helper
  // says, so it is not under `computers`, whose refreshes go to the server.
  desktop: {
    all:           ['desktop'],
    finder: (account: string | null) => [...queryKeys.desktop.all, 'finder', account],
    remoteControl: () => [...queryKeys.desktop.all, 'remote-control'],
    linuxMemory: () => [...queryKeys.desktop.all, 'linux-memory'],
  },
  threads: {
    all:         ['threads'],
    byWorkspace: (wsId: string) => [...queryKeys.threads.all, 'workspace', wsId],
    // ThreadGallery's infinite list. Deliberately UNDER the byWorkspace prefix
    // so the lifecycle feed's prefix invalidation and the gallery's own
    // self-invalidations keep reaching it; the suffix keeps it distinct from
    // the sidebar's finite page entries, which cannot hold InfiniteData.
    gallery:     (wsId: string, archived: boolean) => [...queryKeys.threads.byWorkspace(wsId), { view: 'gallery', archived }],
    // The first `limit` rows, a finite list. The size is in the key because the
    // entry holds exactly that many rows, so a new size must miss the cache.
    // The sidebar's copy that leaves out the person's bots' handed-off
    // threads is an entry of its own: its rows and total differ.
    page:        (wsId: string, limit: number, hideBotWork = false) =>
      hideBotWork
        ? [...queryKeys.threads.byWorkspace(wsId), limit, 0, NO_BOT_WORK]
        : [...queryKeys.threads.byWorkspace(wsId), limit, 0],
    // A shared workspace's group chats, which no other list holds. Under the
    // byWorkspace prefix, so renames, archives, deletes and the feed's
    // invalidations reach them as they reach the workspace's other lists;
    // `insertOptimisticThread` keeps each kind of row to its own lists.
    groupChatsIn: (wsId: string) => [...queryKeys.threads.byWorkspace(wsId), { view: 'group-chats' }],
    groupChats:  (wsId: string, archived: boolean) => [...queryKeys.threads.byWorkspace(wsId), { view: 'group-chats', archived }],
    // The workspace page's paged group chats, a second entry beside the
    // sidebar's finite first page (`groupChats`), as `gallery` sits beside
    // `page`: the sidebar is in the first-load bundle and an infinite query
    // there would bring TanStack's infinite observer with it. Same prefix and
    // `view`, so `groupChatsIn` and the row patchers reach both; `paged` keeps
    // them apart, since one key cannot hold both shapes.
    groupChatPages: (wsId: string, archived: boolean) => [...queryKeys.threads.byWorkspace(wsId), { view: 'group-chats', archived, paged: true }],
    detail:      (threadId: string) => [...queryKeys.threads.all, 'detail', threadId],
    // Each turn that waits for its computer, written only (lib/threadLifecycle/computerWait).
    computerWaits: () => [...queryKeys.threads.all, 'computer-wait'],
    computerWait: (threadId: string) => [...queryKeys.threads.computerWaits(), threadId],
    // The threads a bot handed work to, newest `limit` first. Under the
    // threads prefix, so the rows seed the lifecycle store and take the
    // title and archive patches every other list takes.
    byBotAll:    () => [...queryKeys.threads.all, 'bot'],
    byBot:       (botId: string) => [...queryKeys.threads.byBotAll(), botId],
    botPage:     (botId: string, limit: number, sortBy: string) => [...queryKeys.threads.byBot(botId), limit, sortBy],
    // The bots' own conversations, in no thread list: the bots list carries
    // them, and its read writes them here as a `{threads}` list (`botsQuery`).
    botConversations: () => [...queryKeys.threads.all, 'bot-conversations'],
    // Base for every recent-list variant — invalidation targets this prefix.
    recentAll:   () => [...queryKeys.threads.all, 'recent'],
    recent:      (limit: number) => [...queryKeys.threads.recentAll(), limit],
    sideDrafts:  (threadId: string) => [...queryKeys.threads.all, 'side-drafts', threadId],
    sideChats:   (threadId: string) => [...queryKeys.threads.all, 'side-chats', threadId],
    // How many forks borrow the thread's history, read when its delete dialog opens.
    forkCount:   (threadId: string) => [...queryKeys.threads.all, 'fork-count', threadId],
    // The mutation that makes a fork, which the button, the sidebar's pending
    // row and every other fork button read while it runs.
    fork:        () => [...queryKeys.threads.all, 'fork'],
    // The search across every thread (the command palette). Under the prefix,
    // so a rename, archive or delete rereads the results already on screen.
    searchAll:   () => [...queryKeys.threads.all, 'search'],
    // `workspaceId` / `threadId` narrow it to one workspace or one thread.
    search:      (params: { q: string; kinds?: SearchKind | readonly SearchKind[]; limit: number; paged?: boolean; workspaceId?: string; threadId?: string; since?: string; until?: string }) =>
      [...queryKeys.threads.searchAll(), params],
    // Every turn of one thread that matches, for the thread's find bar.
    find:        (threadId: string, q: string) => [...queryKeys.threads.searchAll(), 'find', threadId, q],
    // What the palette's preview shows of a row.
    searchPreview: (target: SearchPreviewTarget) =>
      [...queryKeys.threads.searchAll(), 'preview', target],
    // The thread's public link: whether it is shared, its URL, what visitors
    // may open. The chat header and every share panel read this one entry.
    share:       (threadId: string) => [...queryKeys.threads.all, 'share', threadId],
    // The wakeups the agent set in the thread, and its price targets from
    // before them. Under the prefix, so a feed reconnect's resync re-reads it.
    wakeups:     (threadId: string) => [...queryKeys.threads.all, 'wakeups', threadId],
    // The commands that outlasted their tool's wait and ran on in the
    // background. Under the prefix for the same reason as the wakeups.
    commands:    (threadId: string) => [...queryKeys.threads.all, 'commands', threadId],
    // What a command has printed, read while the call showing it is open.
    // `nth` tells later calls given the same id apart, in one open panel.
    commandOutput: (threadId: string, source: CommandOutputSource | null, nth: number) =>
      [...queryKeys.threads.all, 'commandOutput', threadId, source, nth],
    // The live progress of every job the server follows in the thread, read
    // while a turn or command runs. Under the prefix for the same reason.
    progress:    (threadId: string) => [...queryKeys.threads.all, 'progress', threadId],
    // What the thread's next call sends ahead of its messages, part by part,
    // read when the context panel opens.
    context:     (threadId: string) => [...queryKeys.threads.all, 'context', threadId],
    // What the thread has used and what it cost, read by the composer's bar
    // and reread as each turn settles.
    usage:       (threadId: string) => [...queryKeys.threads.all, 'usage', threadId],
    // All a bot has used, which its own conversation shows. Any turn that
    // settles may be one of its threads', so the lifecycle feed rereads it.
    botUsageAll: () => [...queryKeys.threads.all, 'botUsage'],
    botUsage:    (botId: string) => [...queryKeys.threads.botUsageAll(), botId],
    // Batched dispatch-liveness read for a turn's hand-off cards: their threads,
    // the hand-offs' own runs, and the steers of those steered into a run
    // already going. The base key targets every id-set variant for
    // invalidation; the concrete key is stable on the SORTED id sets so
    // registration order never churns the cache entry.
    dispatchLivenessAll: () => [...queryKeys.threads.all, 'dispatch-liveness'],
    dispatchLiveness: ({ threads, runs, steers }: { threads: readonly string[]; runs: readonly string[]; steers: readonly string[] }) =>
      [...queryKeys.threads.dispatchLivenessAll(), { threads: [...threads].sort(), runs: [...runs].sort(), steers: [...steers].sort() }],
    // The same read keyed on the threads' run states as well, so a run that
    // starts or settles is a fresh read of how long each has been quiet.
    dispatchActivity: (ids: string[], revision: string) =>
      [...queryKeys.threads.dispatchLivenessAll(), 'activity', [...ids].sort(), revision],
  },
  agentMessages: {
    // How a message an agent sent stands: delivered, the turn it landed in,
    // and whether it closed the report-back of the work its sender was
    // handed. Read through the dispatch liveness route by the message's id,
    // but kept apart from its keys: what patches those reads (a thread's
    // title, its rows) expects their shapes, not this one's.
    status: (messageId: string) => ['agentMessages', 'status', messageId],
  },
  workspaceFiles: {
    all:  ['workspaceFiles'],
    // Every listing and body of one workspace, for a change that rewrites
    // its whole folder (a restore from its backup).
    workspace: (wsId: string) => [...queryKeys.workspaceFiles.all, wsId],
    byWs: (wsId: string, opts?: Record<string, unknown>) => [...queryKeys.workspaceFiles.all, wsId, opts],
    // One file's bytes. `mode` rides in the key because the same path answers
    // in a different shape per reader — paginated text, full source, an
    // ArrayBuffer — and a viewer handed the wrong one renders nothing.
    // `scope` is the workspace id, or, for a share that has no workspace of
    // its own, the panel's mount id, so two shares never read each other's
    // bytes out of one cache. Deliberately under `all` but past the list's
    // options slot: dropping a workspace drops its bodies with it.
    bodies: (scope: string) => [...queryKeys.workspaceFiles.all, scope, 'body'],
    body: (scope: string, path: string, mode: string) => [...queryKeys.workspaceFiles.bodies(scope), path, mode],
  },
  memory: {
    all:       ['memory'],
    user:      () => [...queryKeys.memory.all, 'user'],
    userRead:  (key: string) => [...queryKeys.memory.user(), 'read', key],
    workspace: (wsId: string) => [...queryKeys.memory.all, 'workspace', wsId],
    workspaceRead: (wsId: string, key: string) => [...queryKeys.memory.workspace(wsId), 'read', key],
  },
  mcp: {
    all:       ['mcp'],
    // The account's servers (not workspace-scoped).
    catalog:   () => [...queryKeys.mcp.all, 'catalog'],
    // The account's organization's connectors, as this member sees them.
    orgConnectors: () => [...queryKeys.mcp.all, 'orgConnectors'],
    // Process-global builtins with the user's account-wide toggles.
    builtins:  () => [...queryKeys.mcp.all, 'builtins'],
    // Effective per-workspace server list (builtins + account servers).
    workspace: (wsId: string) => [...queryKeys.mcp.all, 'workspace', wsId],
    // Discovered tool snapshot for one catalog server (the detail view).
    serverTools: (name: string) => [...queryKeys.mcp.all, 'serverTools', name],
    // A connector's own page, one entry for every result it draws. By the
    // server as well as its name, which the user may give to another.
    appPage: (wsId: string, name: string, connector: string, uri: string) => [...queryKeys.mcp.all, 'appPage', wsId, name, connector, uri],
    // A builtin's tools, read from the frozen process registry. Its own family
    // rather than a child of `builtins()`: schemas are fixed for the process
    // lifetime, so a toggle there has nothing to tell this.
    builtinServerTools: (name: string) => [
      ...queryKeys.mcp.all,
      'builtinServerTools',
      name,
    ],
    // Every pre-save check. Under `mcp` so a vault mutation, which answers
    // `missing_secrets` for all of them, drops them with the fan-out.
    probes: () => [...queryKeys.mcp.all, 'probe'],
    // The add form's pre-save check of one address with one set of headers.
    // Both go in the key because the verdict is about the pair: the same URL
    // answers differently once a credential rides along. `headers` is a digest
    // of the map rather than the map itself: a key is cached state, and saying
    // which credential was in hand needs no more than that, while a row the
    // user is still filling in still never collides with the finished one.
    probe: (url: string, headers: string) => [
      ...queryKeys.mcp.probes(),
      url,
      headers,
    ],
  },
  // The layers an agent published on charts, one entry per (workspace,
  // symbol) holding every timeframe, so switching the interval reads the same
  // entry. `symbol` is the display spelling (`chartKeyParts`).
  chartLayers: {
    all:      ['chartLayers'],
    bySymbol: (workspaceId: string, symbol: string) => [...queryKeys.chartLayers.all, workspaceId, symbol],
    // Held by a chart whose workspace is not known yet; never fetched.
    none:     () => [...queryKeys.chartLayers.all, ''],
  },
  // An account replayed on a chart, as a pack's source serves it, and the bars
  // a replay reads for a window the chart's own do not reach. A finished run
  // does not change, so one read per (workspace, source, ref) serves every tab
  // on it; a source reads a ref in the workspace it is asked from.
  chartReplay: {
    all:  ['chartReplay'],
    feed: (workspaceId: string | null, source: string, ref: string) =>
      [...queryKeys.chartReplay.all, 'feed', workspaceId, source, ref],
    tape: (symbol: string, interval: string, chartTz: string | null, start: number, end: number, priceTreatment: string | null) =>
      [...queryKeys.chartReplay.all, 'tape', symbol, interval, chartTz, start, end, priceTreatment],
    closes: (symbol: string) => [...queryKeys.chartReplay.all, 'closes', symbol],
  },
  // The brokerage connectors this build ships. Deliberately its own family
  // rather than a child of `mcp`: it is static and user-independent, so the
  // MCP fan-out has nothing to tell it, and sitting under that prefix meant
  // every server toggle refetched a list whose `staleTime: Infinity` says it
  // can never have changed.
  brokerages: {
    all:  ['brokerages'],
    list: () => [...queryKeys.brokerages.all, 'list'],
    // A server without the pack that keeps the list: no vendors, under a key
    // of its own, so neither answer stands in for the other when the server's
    // packs are read again.
    none: () => [...queryKeys.brokerages.all, 'none'],
  },
  // Skills are per-user and mutable; the mode variant is what the slash menu
  // reads, the manage variant is the full list including disabled rows. A
  // workspace id keys the workspace-effective view (shadowing + disables).
  skills: {
    all:  ['skills'],
    // The scope slot is one of: 'user' (user view), a workspace id
    // (workspace-effective view), or 'all-scopes' (the Plugins inventory) —
    // allScopes and workspaceId are mutually exclusive on the wire.
    list: (
      includeDisabled = false,
      workspaceId: string | null = null,
      allScopes = false,
    ) =>
      [
        ...queryKeys.skills.all, 'list', includeDisabled,
        allScopes ? 'all-scopes' : (workspaceId ?? 'user'),
      ],
    // One file of a skill, SKILL.md by default (the detail view).
    // `scope` is a workspace's id, `org` for the organization's copy, or null
    // for the account's own.
    content: (name: string, scope: string | null = null, path = 'SKILL.md') =>
      [...queryKeys.skills.all, 'content', name, scope ?? 'user', path],
    // The server's upload caps; deployment configuration, so they hold for
    // the life of the page.
    limits: () => [...queryKeys.skills.all, 'limits'],
  },
  // One read carries every subagent plus what the pane needs to edit them
  // (connector names, brokerage flags, limits), so a write lands in one entry.
  subagents: {
    all:  ['subagents'],
    list: () => [...queryKeys.subagents.all, 'list'],
  },
  userVault: {
    all:        ['userVault'],
    secrets:    () => [...queryKeys.userVault.all, 'secrets'],
    blueprints: () => [...queryKeys.userVault.all, 'blueprints'],
  },
  // Installed Agent Plugins packages. Their components live in the mcp and
  // skills caches; mutations here invalidate the whole fan-out.
  plugins: {
    all:    ['plugins'],
    list:   () => [...queryKeys.plugins.all, 'list'],
    // Under `all` so an install anywhere refreshes each entry's `installed`.
    marketplace: () => [...queryKeys.plugins.all, 'marketplace'],
  },
  // The organization catalog. A change to one item moves the list's
  // waiting strip and badges too, so every read sits under `all`. A version
  // never changes once written, so its files and a diff between two are kept
  // per version.
  orgCatalog: {
    all:    ['orgCatalog'],
    list:   () => [...queryKeys.orgCatalog.all, 'list'],
    item:   (itemId: string) => [...queryKeys.orgCatalog.all, 'item', itemId],
    events: (itemId: string) => [...queryKeys.orgCatalog.all, 'events', itemId],
    diff:   (itemId: string, from: number, to: number) => [...queryKeys.orgCatalog.all, 'diff', itemId, from, to],
  },
  // The knowledge bases. A base is a Drive space, so its entries and their
  // histories sit under the space's Drive prefix: its change feed and a
  // publish read them again with the rest of it. What a source was published
  // as is keyed by the source, which no one base holds.
  knowledge: {
    all:      ['knowledge'],
    entries:  (space: string) => [...queryKeys.drive.space(space), 'knowledge', 'entries'],
    lookup:   (space: string) => [...queryKeys.drive.space(space), 'knowledge', 'lookup'],
    entry:    (space: string, root: string) => [...queryKeys.drive.space(space), 'knowledge', 'entry', root],
    history:  (space: string, root: string) => [...queryKeys.drive.space(space), 'knowledge', 'history', root],
    publishedAs: (source: string) => [...queryKeys.knowledge.all, 'published-as', source],
  },
  // The Drive. A space's change feed invalidates everything under its
  // `space` prefix at once; a body is keyed by the bytes it holds (sha256),
  // so a change reads the new bytes without throwing the old ones away.
  drive: {
    all:      ['drive'],
    spaces:   () => [...queryKeys.drive.all, 'spaces'],
    space:    (space: string) => [...queryKeys.drive.all, 'space', space],
    list:     (space: string, path: string) => [...queryKeys.drive.space(space), 'list', path],
    folders:  (space: string) => [...queryKeys.drive.space(space), 'folders'],
    entry:    (space: string, path: string) => [...queryKeys.drive.space(space), 'entry', path],
    entryById: (space: string, id: string) => [...queryKeys.drive.space(space), 'entry-id', id],
    versions: (space: string, entryId: string) => [...queryKeys.drive.space(space), 'versions', entryId],
    trash:    (space: string) => [...queryKeys.drive.space(space), 'trash'],
    trashPage: (space: string, limit: number) => [...queryKeys.drive.trash(space), limit],
    body:     (space: string, entryId: string, sha: string, mode: string) => [...queryKeys.drive.all, 'body', space, entryId, sha, mode],
    // A memo list per sort and filter, under the space so every change reads it again.
    memos:    (space: string, params: DriveMemoQuery) => [...queryKeys.drive.space(space), 'memos', params],
    record:   (space: string, entryId: string) => [...queryKeys.drive.space(space), 'record', entryId],
    // A version's text and a head's attribution are fixed by the version they
    // came from, so they sit outside the space and a save never reads them
    // again. A clear takes versions away, so it drops the entry's (`…Of`).
    // A text is keyed by the file's name too, which picks the reader for bytes
    // saved with no type that says; the sha stays last, where its reader looks.
    versionTextOf: (space: string, entryId: string) => [...queryKeys.drive.all, 'text', space, entryId],
    versionText: (space: string, entryId: string, name: string, seq: number, sha: string) => [...queryKeys.drive.versionTextOf(space, entryId), name, seq, sha],
    attributions: (space: string) => [...queryKeys.drive.all, 'attribution', space],
    attributionOf: (space: string, entryId: string) => [...queryKeys.drive.attributions(space), entryId],
    attribution: (space: string, entryId: string, seq: number, sha: string) => [...queryKeys.drive.attributionOf(space, entryId), seq, sha],
    /** Apart from the space's own keys, so reading the space again does not ask the feed again. */
    changes:  (space: string) => [...queryKeys.drive.all, 'changes', space],
    // Open comments and unread answers per file, for the list markers. Apart
    // from the space too: a comment event names the owner's Home, not a space,
    // so it reads every space's again by `commentCountsAll`.
    // The files of a space shared by link, which its rows mark.
    linksAll: ['drive', 'links'],
    links:    (space: string) => [...queryKeys.drive.linksAll, space],
    // How the files a record kept copies of stand now. Apart from the space,
    // since one record's can be in several: a change to any reads them again.
    keptNowAll: ['drive', 'kept-now'],
    keptNow:  (kind: string, id: string) => [...queryKeys.drive.keptNowAll, kind, id],
    commentCountsAll: ['drive', 'comment-counts'],
    commentCounts: (space: string) => [...queryKeys.drive.commentCountsAll, space],
    // Where an HTML file is framed. Apart from the space's own keys, which a
    // change to its files reads again: its grant holds until it runs out.
    pageGrant: (space: string, entryId: string) => [...queryKeys.drive.all, 'page-grant', space, entryId],
  },
  sharedWorkspaces: {
    all:     ['sharedWorkspaces'],
    list:    () => [...queryKeys.sharedWorkspaces.all, 'list'],
    people: (userId: string | undefined, orgId: string | null | undefined, teamIds: string[]) =>
      [...queryKeys.sharedWorkspaces.all, 'people', userId, orgId, teamIds],
    members: (wsId: string) => [...queryKeys.sharedWorkspaces.all, 'members', wsId],
    team:    (wsId: string) => [...queryKeys.sharedWorkspaces.all, 'team', wsId],
    roster:  (wsId: string, teamId: string) => [...queryKeys.sharedWorkspaces.team(wsId), teamId],
    // The bots in it (`/shared-workspaces/{id}/bots`), and under it those
    // that can be called in one of its chats (`?thread_id=`), so reading the
    // workspace's again reads its chats' too.
    allBots: () => [...queryKeys.sharedWorkspaces.all, 'bots'],
    bots:    (wsId: string) => [...queryKeys.sharedWorkspaces.allBots(), wsId],
    botsIn:  (wsId: string, threadId: string) => [...queryKeys.sharedWorkspaces.bots(wsId), 'thread', threadId],
  },
  // A group chat's messages (`/threads/{id}/posts`), written live by the feed's
  // `thread_post`. Not under `threads`: a thread patch's prefix invalidations
  // would read every message again.
  threadPosts: {
    all:    ['threadPosts'],
    thread: (threadId: string) => [...queryKeys.threadPosts.all, threadId],
    /** A message's comments: under its chat's key, so a chat read again reads them too. */
    comments: (threadId: string, postId: string) => [...queryKeys.threadPosts.thread(threadId), 'comments', postId],
    /** The chat's calls whose bots are still at work. */
    calls: (threadId: string) => [...queryKeys.threadPosts.thread(threadId), 'calls'],
    /** Every file's spot chains in a chat, for a post that lands on whichever file it names. */
    allSpots: (threadId: string) => [...queryKeys.threadPosts.thread(threadId), 'spots'],
    /** The spot chains on one file of a post: posts too, so a chat read again reads them. */
    spots: (threadId: string, postId: string, fileId: string) => [...queryKeys.threadPosts.allSpots(threadId), postId, fileId],
  },
  // A post's file: its short-lived link, and its bytes where the link has no
  // URL. Apart from `threadPosts`, which the feed reads again on a reconnect.
  threadPostFiles: {
    all:     ['threadPostFiles'],
    link:    (threadId: string, postId: string, fileId: string, download: boolean) =>
      [...queryKeys.threadPostFiles.all, 'link', threadId, postId, fileId, download ? 'download' : 'open'],
    content: (threadId: string, postId: string, fileId: string) =>
      [...queryKeys.threadPostFiles.all, 'content', threadId, postId, fileId],
    /** The file as its viewer in the panel reads it, by how its name reads it. */
    body:    (threadId: string, postId: string, fileId: string, mode: string) =>
      [...queryKeys.threadPostFiles.all, 'body', threadId, postId, fileId, mode],
    /** An HTML file's text with the page bridge in it. */
    page:    (threadId: string, postId: string, fileId: string, inject: 'comments' | 'view') =>
      [...queryKeys.threadPostFiles.all, 'page', threadId, postId, fileId, inject],
    /** Where the workspace has a post's file, once saved there: by file id, whichever post's copy is read. */
    places:  () => [...queryKeys.threadPostFiles.all, 'place'],
    place:   (fileId: string) => [...queryKeys.threadPostFiles.places(), fileId],
  },
  // The user's order attempts. The list is paged by the server on a keyset
  // cursor, so a filter set is its own list rather than a client-side view of
  // one: the key carries the filters, and changing one starts a new page 1.
  orders: {
    all:    ['orders'],
    lists:  () => [...queryKeys.orders.all, 'list'],
    any:    () => [...queryKeys.orders.all, 'any'],
    list:   (filters: Record<string, string>) => [...queryKeys.orders.lists(), filters],
    /** Under the lists: whatever leaves those a row short can add a filter value. */
    facets: () => [...queryKeys.orders.lists(), 'facets'],
    detail: (attemptId: string) => [...queryKeys.orders.all, 'detail', attemptId],
  },
  // The copies an order or a trading plan keeps, by digest. Apart from the
  // orders: the bytes never change, so nothing that moves an order reads them again.
  keptFiles: {
    all:     ['kept-files'],
    content: (kind: string, id: string, sha: string) => [...queryKeys.keptFiles.all, 'content', kind, id, sha],
    body:    (kind: string, id: string, sha: string, name: string) => [...queryKeys.keptFiles.all, 'body', kind, id, sha, name],
  },
  // One family so a mutation invalidates the list, every run history and the
  // run feed together: pausing or triggering an automation changes all three.
  automations: {
    all:        ['automations'],
    lists:      () => [...queryKeys.automations.all, 'list'],
    list:       (params: Record<string, unknown>) => [...queryKeys.automations.lists(), params],
    executions: (automationId: string) => [...queryKeys.automations.all, 'executions', automationId],
    runs:       () => [...queryKeys.automations.all, 'runs'],
    waiting:    (threadId: string) => [...queryKeys.automations.all, 'waiting', threadId],
  },
  // The chats an automation can deliver to, per workspace (null: an
  // automation with no workspace). Its own root: an
  // automation write changes none of them, and each read asks the messaging
  // service to list every chat again.
  automationDelivery: {
    all:     ['automationDelivery'],
    options: (workspaceId: string | null) => [...queryKeys.automationDelivery.all, 'options', workspaceId],
  },
  // Actions the agent asked to take from a command that wait on the user. The
  // user feed invalidates the pending list when one arrives or is answered.
  cliApprovals: {
    all:     ['cliApprovals'],
    pending: () => [...queryKeys.cliApprovals.all, 'pending'],
  },
  // Vendor Terms of Service waiting on the user. The user feed invalidates the
  // pending list whenever it changes.
  vendorTerms: {
    all:     ['vendorTerms'],
    pending: () => [...queryKeys.vendorTerms.all, 'pending'],
  },
  // Per-symbol quote cache — the unified snapshot layer (see lib/quotes/).
  // Key = uppercase legacy symbol spelling (indexes stripped of a leading '^').
  // Interim keying until Phase 4 re-keys on the canonical instrument_key.
  quote: {
    all:    ['quote'],
    detail: (symbol: string) => [...queryKeys.quote.all, symbol],
  },
  // A ticker's latest trading session as a line (lib/bars/sessionQuery).
  // Key = display spelling.
  intradaySession: {
    all:    ['intradaySession'],
    detail: (symbol: string) => [...queryKeys.intradaySession.all, symbol],
  },
  insights: {
    all:         ['insights'],
    // Today's briefs, in one language. `todays` is every language's.
    todays:      () => [...queryKeys.insights.all, 'today'],
    today:       (language: string) => [...queryKeys.insights.todays(), language],
    // Today's market-wide brief, as markdown for the agent.
    marketBrief: (language: string) => [...queryKeys.insights.all, 'market-brief', language],
  },
  // The user's watchlists themselves (id, name), for picking one. What is on
  // the default list is read under `['watchlistData']` (packs/finance/hooks/membershipQueries).
  watchlists: {
    all:   ['watchlists'],
    list:  () => [...queryKeys.watchlists.all, 'list'],
    // One list's entries by id, for a list other than the default one.
    items: (id: string) => [...queryKeys.watchlists.all, 'items', id],
  },
  // The US session (open, pre, after, closed), which every quote row's
  // extended-hours split reads.
  marketStatus: () => ['marketStatus'],
};

/**
 * Marks a query as observed cache-only *by choice* — its arguments are complete
 * and its queryFn would succeed, it simply must not fetch on its own schedule.
 * Carrying it is what lets `refetchCacheOnlyLists`
 * (lib/threadLifecycle/feedClient.ts) fetch a query behind `enabled: false`.
 *
 * Never put it on a query that is disabled because an argument is missing:
 * those queryFns throw on the absent id, and the parked error is then read as a
 * real failure by whatever watches the query — which is how a thread lookup
 * with no id once evicted the user from every /chat route.
 */
export const CACHE_ONLY_META = { cacheOnly: true } as const;

/** Reader for {@link CACHE_ONLY_META} — keeps the flag's name in one module. */
export function isCacheOnlyMeta(meta: QueryMeta | undefined): boolean {
  return meta?.cacheOnly === true;
}
