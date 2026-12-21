// What `la catalog` and `la admin catalog` share: the catalog's records as the server
// sends them, and how a command names a skill, a version or a team in it.
import { CLI_NAME } from "../name.js";
import { CliError, Exit, usage } from "../errors.js";
import type { Api } from "../http.js";

export interface Team {
  id: string;
  name: string;
}

export interface Audience {
  org: boolean;
  teams: Team[];
}

export interface Item {
  item_id: string;
  kind: "skill";
  name: string;
  description: string;
  live_version: number | null;
  draft_version: number | null;
  last_version: number;
  audience: Audience;
  reaches_me: boolean;
  maintainer: boolean;
  waiting: boolean;
  shadows_own: boolean;
  live_note: string | null;
  live_published_at: string | null;
  updated_at: string;
}

export interface Page {
  items: Item[];
  can_publish: boolean;
  /** Where the viewer may deploy. */
  deployer: Audience;
  /** The viewer's own teams, the ones a request may name. */
  teams: Team[];
}

export interface Version {
  version: number;
  note: string | null;
  publisher_name: string | null;
  published_at: string;
  content_hash: string;
  file_count: number;
  archive_bytes: number;
  live: boolean;
  draft: boolean;
}

export interface Request {
  request_id: string;
  org: boolean;
  teams: Team[];
  note: string;
  requested_by_name: string | null;
  requested_at: string;
}

export interface Detail extends Item {
  versions: Version[];
  maintainers: { user_id: string; name: string | null; email: string | null }[];
  requests: Request[];
}

export const CATALOG = "/api/v1/org-catalog";

/** Whom an audience or a request names, as a sentence ends or a table cell reads:
 *  "the organization", "Equity and Macro", "no one". */
export function audienceOf({ org, teams }: { org: boolean; teams: readonly { name: string }[] }): string {
  const names = [...(org ? ["the organization"] : []), ...teams.map((t) => t.name)];
  if (names.length === 0) return "no one";
  return names.length === 1 ? names[0]! : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`;
}

export const catalogPage = (api: Api) => api.json<Page>("GET", `${CATALOG}/items`);

/** The item `name` names in a listing, matched exactly. */
export function itemIn(page: Page, name: string): Item {
  const found = page.items.find((i) => i.name === name);
  if (!found) throw new CliError(`No skill named "${name}" in the catalog; \`${CLI_NAME} catalog list\` shows what is there`, Exit.notFound);
  return found;
}

/** The item `name` names: the catalog is listed and its names matched exactly. */
export async function itemNamed(api: Api, name: string): Promise<Item> {
  return itemIn(await catalogPage(api), name);
}

export function versionOf(raw: string): number {
  const version = Number(raw.replace(/^v/, ""));
  if (!Number.isInteger(version) || version < 1) throw new CliError(`"${raw}" is not a version number`, Exit.usage);
  return version;
}

/** The ids of the teams `names` name among `known`: each name matched whole,
 *  in any case, or a team's id. A name no team has, or one two teams share,
 *  is a usage error listing the names there are. */
export function teamIds(names: readonly string[], known: readonly Team[]): string[] {
  const teams = [...new Map(known.map((t) => [t.id, t])).values()];
  const listing = () =>
    teams.length ? `the teams you can name: ${teams.map((t) => t.name).sort().join(", ")}` : "you can name no team here";
  const ids = names.map((name) => {
    const byId = teams.find((t) => t.id === name);
    if (byId) return byId.id;
    const found = teams.filter((t) => t.name.toLowerCase() === name.toLowerCase());
    if (found.length === 1) return found[0]!.id;
    if (found.length === 0) throw usage(`No team named "${name}"; ${listing()}`);
    throw usage(`"${name}" names ${found.length} teams (${found.map((t) => `${t.name}: ${t.id}`).join(", ")}); name one by its id`);
  });
  return [...new Set(ids)];
}
