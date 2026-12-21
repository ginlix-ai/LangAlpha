// `la admin catalog`: the organization skill catalog's writes, for its admins and a skill's
// maintainers. Hidden from `la --help`; `la admin --help` lists them. Sent with a computer's
// token, each one waits for the user's OK in the app (the server holds it; `Api.send` waits).
import { resolve } from "node:path";
import { CLI_NAME } from "../name.js";
import { CliError, Exit, usage } from "../errors.js";
import { p } from "../http.js";
import { print, table } from "../output.js";
import { zipSkillFolder } from "../zip.js";
import { audienceOf, CATALOG, catalogPage, type Detail, type Item, itemIn, itemNamed, type Team, teamIds, versionOf } from "./catalogApi.js";
import type { Args, Flag } from "../args.js";
import { command, type Command } from "./command.js";
import { when } from "./driveApi.js";

const NOTE: Flag = { type: "string", value: "T", required: true, help: "what this is for, shown to whoever approves or reads it" };
const ORG: Flag = { type: "bool", help: "the whole organization" };
const TEAM: Flag = { type: "string", value: "NAME", repeat: true, help: "a team by its name or id; repeat for each team" };

const item = (id: string) => CATALOG + p`/items/${id}`;

/** The audience the flags name, as a body sends it: exactly one of `--org`, `--team` (each
 *  named among `known`) or, where the command takes it, `--none` (whether it was given). */
function audienceArgs(args: Args<"org" | "team">, known: readonly Team[], none?: boolean): { org: boolean; team_ids: string[] } {
  const org = args.has("org");
  const teams = args.all("team");
  if ([org, teams.length > 0, none === true].filter(Boolean).length !== 1)
    throw usage(`Pass exactly one of ${none === undefined ? "--org or --team" : "--org, --team or --none"}`);
  return { org, team_ids: teams.length ? teamIds(teams, known) : [] };
}

export const adminCatalog: Command[] = [
  command({
    words: ["admin", "catalog", "publish"],
    summary:
      "publish a skill folder as the next version of the catalog skill its SKILL.md names (a new skill when the catalog has none by that name): live at once, or with --draft only you get it until it is made live",
    operands: ["folder"],
    flags: {
      note: { ...NOTE, help: "what changed in this version, kept with it" },
      draft: { type: "bool", help: `publish as a draft: only you get it until \`${CLI_NAME} admin catalog live\` makes it live` },
    },
    hidden: true,
    async run({ api, args, json }) {
      const body = zipSkillFolder(resolve(args.op("folder")));
      const query = { note: args.str("note"), draft: args.has("draft") ? "true" : undefined };
      const out = await api.json<{ item: Item; version: number; created: boolean }>("POST", `${CATALOG}/publish-zip`, {
        body,
        contentType: "application/zip",
        query,
      });
      const state = args.has("draft") ? "a draft (only you get it until it is made live)" : "live";
      const fresh = out.created ? " A new skill reaches no one until an admin sets its audience." : "";
      print(json, out, () => `Published ${out.item.name} v${out.version}, ${state}.${fresh}`);
    },
  }),
  command({
    words: ["admin", "catalog", "live"],
    summary: "make a version of a catalog skill the live one, the draft or an earlier version (a rollback); its audience gets it on their next turn",
    operands: ["name", "version"],
    hidden: true,
    async run({ api, args, json }) {
      const { item_id, name } = await itemNamed(api, args.op("name"));
      const version = versionOf(args.op("version"));
      const d = await api.json<Detail>("POST", `${item(item_id)}/live`, { body: { version } });
      print(json, d, () => `${name} v${version} is live.`);
    },
  }),
  command({
    words: ["admin", "catalog", "unpublish"],
    summary: `take a catalog skill's live version down, so it reaches no one; its versions stay, and \`${CLI_NAME} admin catalog live\` puts one back`,
    operands: ["name"],
    hidden: true,
    async run({ api, args, json }) {
      const { item_id, name, live_version } = await itemNamed(api, args.op("name"));
      if (live_version === null) throw new CliError(`${name} has no live version to take down`, Exit.conflict);
      const d = await api.json<Detail>("POST", `${item(item_id)}/unpublish`, { query: { version: live_version } });
      print(json, d, () => `${name} v${live_version} is no longer live; it reaches no one.`);
    },
  }),
  command({
    words: ["admin", "catalog", "discard"],
    summary: "drop a catalog skill's draft; the version stays in its history and the live one is untouched",
    operands: ["name"],
    hidden: true,
    async run({ api, args, json }) {
      const { item_id, name, draft_version } = await itemNamed(api, args.op("name"));
      if (draft_version === null) throw new CliError(`${name} has no draft to discard`, Exit.conflict);
      const d = await api.json<Detail>("DELETE", `${item(item_id)}/draft`, { query: { version: draft_version } });
      print(json, d, () => `Dropped ${name}'s draft, v${draft_version}; it stays in the history.`);
    },
  }),
  command({
    words: ["admin", "catalog", "maintainers", "add"],
    summary: "make someone a maintainer of a catalog skill, by email: a maintainer publishes its versions and makes one live",
    operands: ["name", "email"],
    hidden: true,
    async run({ api, args, json }) {
      const { item_id, name } = await itemNamed(api, args.op("name"));
      const email = args.op("email");
      const d = await api.json<Detail>("POST", `${item(item_id)}/maintainers`, { body: { email } });
      print(json, d, () => `${email} maintains ${name}.`);
    },
  }),
  command({
    words: ["admin", "catalog", "maintainers", "remove"],
    summary: "stop someone maintaining a catalog skill, by email",
    operands: ["name", "email"],
    hidden: true,
    async run({ api, args, json }) {
      const { item_id, name } = await itemNamed(api, args.op("name"));
      const email = args.op("email");
      const { maintainers } = await api.json<Detail>("GET", item(item_id));
      const who = maintainers.find((m) => m.email?.toLowerCase() === email.toLowerCase());
      if (!who) {
        const known = maintainers.map((m) => m.email ?? m.name ?? m.user_id).join(", ") || "none";
        throw new CliError(`${email} does not maintain ${name}; its maintainers: ${known}`, Exit.notFound);
      }
      const { user_id } = who;
      const res = await api.send("DELETE", item(item_id) + p`/maintainers/${user_id}`);
      // No content: the caller removed themselves and no longer sees the skill.
      const visible = res.status !== 204;
      await res.body?.cancel();
      print(json, { item_id, user_id, removed: true, visible }, () =>
        visible ? `${email} no longer maintains ${name}.` : `${email} no longer maintains ${name}, and you no longer see it.`,
      );
    },
  }),
  command({
    words: ["admin", "catalog", "ask"],
    summary: "ask an admin to give a catalog skill an audience, the organization or teams of yours, with a note on why",
    operands: ["name"],
    flags: { note: { ...NOTE, help: "why they should get it" }, org: ORG, team: { ...TEAM, help: "a team of yours by its name or id; repeat for each team" } },
    hidden: true,
    async run({ api, args, json }) {
      const page = await catalogPage(api);
      const { item_id, name } = itemIn(page, args.op("name"));
      const { org, team_ids } = audienceArgs(args, page.teams);
      const d = await api.json<Detail>("POST", `${item(item_id)}/requests`, { body: { org, team_ids, note: args.str("note") } });
      print(json, d, () => `Asked for ${name} to reach ${audienceOf({ org, teams: page.teams.filter((t) => team_ids.includes(t.id)) })}.`);
    },
  }),
  command({
    words: ["admin", "catalog", "audience"],
    summary:
      "set who a catalog skill's live version reaches, replacing its audience: the whole organization, the teams named, or no one",
    operands: ["name"],
    flags: { org: ORG, team: TEAM, none: { type: "bool", help: "no one" } },
    hidden: true,
    async run({ api, args, json }) {
      const page = await catalogPage(api);
      const { item_id, name, audience } = itemIn(page, args.op("name"));
      // A team may be named to keep it, or dropped, though the caller could not add it.
      const body = audienceArgs(args, [...page.deployer.teams, ...audience.teams], args.has("none"));
      const expected = { org: audience.org, team_ids: audience.teams.map((t) => t.id) };
      const d = await api.json<Detail>("PUT", `${item(item_id)}/audience`, { body: { ...body, expected } });
      print(json, d, () => `${name} now reaches ${audienceOf(d.audience)}.`);
    },
  }),
  command({
    words: ["admin", "catalog", "requests"],
    summary: "list the open requests for a catalog skill's audience: who asked, for whom, and why",
    operands: ["name"],
    hidden: true,
    async run({ api, args, json }) {
      const { item_id } = await itemNamed(api, args.op("name"));
      const { requests } = await api.json<Detail>("GET", item(item_id));
      const rows = requests.map((r) => ({
        id: r.request_id,
        asked_by: r.requested_by_name ?? "a colleague",
        for: audienceOf(r),
        note: r.note,
        asked: when(r.requested_at),
      }));
      print(json, requests, () => (rows.length ? table(rows, ["id", "asked_by", "for", "note", "asked"]) : "No open requests."));
    },
  }),
  command({
    words: ["admin", "catalog", "dismiss"],
    summary: `dismiss an open request for a catalog skill's audience, by the id \`${CLI_NAME} admin catalog requests\` shows`,
    operands: ["request-id"],
    hidden: true,
    async run({ api, args, json }) {
      const request_id = args.op("request-id");
      await api.call("DELETE", CATALOG + p`/requests/${request_id}`);
      print(json, { request_id, dismissed: true }, () => `Dismissed request ${request_id}.`);
    },
  }),
];
