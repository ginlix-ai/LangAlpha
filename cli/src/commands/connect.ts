import { spawn, spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { homedir, hostname, userInfo } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { requireSecretSafe } from "../credentials.js";
import { CliError, Exit, usage } from "../errors.js";
import { Api, p } from "../http.js";
import { deviceLogin, discover } from "../login.js";
import { CLI_NAME, displayName } from "../name.js";
import { print, printable } from "../output.js";
import { ask, command, confirm, type Row, YES } from "./command.js";
import { checkSupported } from "./computers.js";

/** Progress goes to stderr, so stdout holds only the computer added. */
const say = (line: string) => void process.stderr.write(`${printable(line)}\n`);

/** What stops this computer before anyone is asked to sign in for it. */
function refuseHere(): void {
  if (process.platform === "darwin") {
    throw new CliError(`On a Mac, add it from the ${displayName} desktop app instead.`, Exit.error);
  }
  if (process.platform === "win32") throw new CliError("Run this inside WSL, not in Windows itself.", Exit.error);
  if (process.platform !== "linux") throw new CliError(`This needs Linux, not ${process.platform}.`, Exit.error);
  if (process.getuid?.() === 0) throw new CliError("Run this as your regular Linux user, without sudo.", Exit.error);
  if (spawnSync("systemctl", ["--user", "show-environment"], { stdio: "ignore" }).status !== 0) {
    throw new CliError(
      "This needs a systemd user session. On WSL, enable systemd and restart the distribution.",
      Exit.error,
    );
  }
}

/** The host keys of the helpers this login runs, one per server it is paired
 *  with, as each helper states its own. A computer on the account that pins
 *  one of them is this one. */
export function helperFingerprints(home = homedir()): Set<string> {
  const base = join(home, ".langalpha/helpers");
  const found = new Set<string>();
  for (const name of existsSync(base) ? readdirSync(base) : []) {
    const state = join(base, name, "state/state");
    const line = existsSync(state) ? /^fingerprint=(SHA256:\S+)$/m.exec(readFileSync(state, "utf8")) : null;
    if (line) found.add(line[1]!);
  }
  return found;
}

/** An API that acts for whoever approves the sign-in, which is asked for even
 *  where one is saved: that may be another account's, and what it lets in is a
 *  whole machine. It lives only in this process, since the agent this lets in
 *  can read the login's files. */
async function signedIn(api: Api): Promise<Api> {
  const how = await discover(api);
  if (!how.auth_required || (!api.credential.saved && (await api.credential.token()))) return api;
  const token = how.issuer && how.client_id
    ? await deviceLogin({ issuer: how.issuer, clientId: how.client_id, scopes: how.scopes }, say) : undefined;
  if (token) return new Api({ baseUrl: api.baseUrl, token: async () => token, renew: async () => false });
  if (!(await api.credential.token())) {
    throw new CliError(`Sign in first with \`${CLI_NAME} login --server ${api.baseUrl}\`.`, Exit.auth);
  }
  say(`Using the sign-in saved here for ${api.baseUrl}.`);
  return api;
}

/** The installer's exit status when it left a live pairing as it was. */
const STILL_PAIRED = 3;

/** Run the server's installer, the one its own command pipes to ``sh``. The
 *  script goes in on stdin, since the pairing it carries is a secret. It
 *  leaves the advice for someone running it by hand to this command. */
function install(script: string, replace = false): Promise<{ code: number | null; why: string }> {
  return new Promise((resolve, reject) => {
    const env = { ...process.env, LANGALPHA_INSTALLER_CALLER: "cli", LANGALPHA_PAIR_AGAIN: replace ? "yes" : "" };
    const child = spawn("sh", ["-s"], { env, stdio: ["pipe", "pipe", "pipe"] });
    let why = "";
    createInterface({ input: child.stdout }).on("line", (line) => say(`  ${line}`));
    createInterface({ input: child.stderr }).on("line", (line) => {
      if (line.trim()) why = line;
    });
    child.on("error", reject);
    // A script that stops early closes its stdin with some of it unread.
    child.stdin.on("error", () => {});
    child.on("close", (code) => resolve({ code, why }));
    child.stdin.end(script);
  });
}

/** Pair this machine; the ready pairing holds its target and probe. */
async function pair(api: Api, unattended: boolean): Promise<Row> {
  const pairing = await api.json<Row>("POST", "/api/v1/computers/ssh/pairings", { body: {} });
  if (!pairing.linux_helper_command) {
    throw new CliError(`${api.baseUrl} does not offer the helper this needs.`, Exit.error);
  }
  const path = p`/api/v1/computers/ssh/pairings/${String(pairing.token)}`;
  const script = await (await api.send("GET", `${path}/linux-helper`, { accept: "text/plain" })).text();
  let ran = await install(script);
  if (ran.code === STILL_PAIRED) {
    // Paired by another account, or for a computer that was never added.
    const taken = "The helper here is already connected, but no computer in your account uses it";
    if (unattended) throw new CliError(`${taken}. Run this without --yes to replace that connection.`, Exit.conflict);
    await ask(`${taken}. Replace that connection`);
    ran = await install(script, true);
  }
  const now = await api.json<Row>("GET", path);
  // The server reaches the machine before the helper keeps what it was given, so both must say so.
  if (ran.code === 0 && now.status === "ready") return now;
  const said = (now.error as Row | null)?.message;
  throw new CliError(typeof said === "string" && said ? said : ran.why || "The helper did not connect.", Exit.error);
}

export const connect = command({
  words: ["connect"],
  summary: `add the Linux or WSL computer you run this on to ${displayName}`,
  flags: {
    name: { type: "string", value: "N", help: "what to call it (default: its hostname)" },
    yes: YES,
  },
  async run({ api: given, args, json }) {
    refuseHere();
    // A sign-in goes to this server, and what it answers is run here.
    requireSecretSafe(given.baseUrl);
    const name = args.str("name")?.trim() || undefined;
    if (args.str("name") !== undefined && !name) throw usage("--name needs a name");
    await confirm(args, `Your ${displayName} agent on ${given.baseUrl} will be able to run commands on ${hostname()} as ${userInfo().username}`);
    const api = await signedIn(given);

    // Before pairing, which would retire the login a live computer uses.
    const here = helperFingerprints();
    const { computers } = await api.json<{ computers: Row[] }>("GET", "/api/v1/computers");
    const known = computers.find((c) => here.has(String((c.ssh as Row | null)?.fingerprint)));
    if (known) {
      if ((known.ssh as Row).tunnel_connected === false) {
        throw new CliError(
          `This computer is already added as ${known.name}, but it is offline. Open it in ${api.baseUrl} and choose Reconnect.`,
          Exit.conflict,
        );
      }
      print(json, known, () => `This computer is already added as ${known.name}.`);
      return;
    }

    say("Installing the helper for your user...");
    const { target, probe } = (await pair(api, args.has("yes"))) as { target: Row; probe: Row };
    const ssh = { ...target, host_key: probe.host_key, root_dir: probe.suggested_root_dir };
    const add = (named?: string) => api.json<Row>("POST", "/api/v1/computers", { body: { kind: "ssh", name: named, ssh } });
    try {
      checkSupported(probe);
      const computer = await add(name).catch((e: unknown) => {
        if (!(e instanceof CliError) || e.reason !== "name_taken") throw e;
        // It is paired by now, so a name is not worth failing over: the server numbers its own.
        say(`You already have a computer called ${name}.`);
        return add();
      });
      print(json, computer, () => `Added this computer as ${computer.name}. Open ${api.baseUrl} to use it.`);
    } catch (e) {
      if (!(e instanceof CliError)) throw e;
      const again = args.has("yes") ? "Run this again without --yes" : "Run this again";
      throw new CliError(`${e.message}\nThe helper is connected, but adding the computer did not finish. ${again}.`, e.code, e);
    }
  },
});
