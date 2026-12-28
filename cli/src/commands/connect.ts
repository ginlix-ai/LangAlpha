import { spawn, spawnSync } from "node:child_process";
import { hostname, userInfo } from "node:os";
import { createInterface } from "node:readline";
import { requireSecretSafe } from "../credentials.js";
import { CliError, Exit, usage } from "../errors.js";
import { p } from "../http.js";
import { displayName } from "../name.js";
import { print, printable } from "../output.js";
import { ask, command, confirm, YES } from "./command.js";

/** What stops this computer before the installer is fetched for it. */
function refuseHere(): void {
  if (process.platform === "darwin") {
    throw new CliError(`On a Mac, add it from the ${displayName} desktop app instead.`, Exit.error);
  }
  if (process.platform === "win32") {
    throw new CliError(`In Windows, run the command ${displayName} shows for Windows, in PowerShell. This one is for Linux and WSL.`, Exit.error);
  }
  if (process.platform !== "linux") throw new CliError(`This needs Linux, not ${process.platform}.`, Exit.error);
  if (process.getuid?.() === 0) throw new CliError("Run this as your regular Linux user, without sudo.", Exit.error);
  if (spawnSync("systemctl", ["--user", "show-environment"], { stdio: "ignore" }).status !== 0) {
    throw new CliError(
      "This needs a systemd user session. On WSL, enable systemd and restart the distribution.",
      Exit.error,
    );
  }
}

/** The pairing's code, in the environment since any login here can read an argument. */
const CODE = "LANGALPHA_CODE";

/** What a live pairing the installer left as it was, its helper running, is to
 *  the person, by the installer's exit status. */
const KEPT: Record<number, { is: string; replacing: string }> = {
  3: {
    is: `The helper is running, and already connected to a computer. If ${displayName} shows that one offline, use Reconnect there`,
    replacing: "Replacing the connection cuts off the computer that uses it",
  },
  4: {
    is: `This computer is connected to another ${displayName} account`,
    replacing: "Replacing the connection takes that account's computer offline",
  },
};

/** Run the server's installer, the one its own command pipes to ``sh``. What
 *  it prints is the progress; what it said last is why it stopped. */
function install(script: string, replace = false): Promise<{ code: number | null; why: string }> {
  return new Promise((resolve, reject) => {
    const env = { ...process.env, LANGALPHA_INSTALLER_CALLER: "cli", LANGALPHA_PAIR_AGAIN: replace ? "yes" : "" };
    const child = spawn("sh", ["-s"], { env, stdio: ["pipe", "pipe", "pipe"] });
    let why = "";
    createInterface({ input: child.stdout }).on("line", (line) => process.stderr.write(`${printable(line)}\n`));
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

export const connect = command({
  words: ["connect"],
  summary: `connect the Linux or WSL computer you run this on, by the command ${displayName} shows under New computer`,
  flags: { yes: YES },
  async run({ api, args, json }) {
    refuseHere();
    const code = process.env[CODE]?.trim();
    if (!code) throw usage(`Copy the whole command from ${displayName}, starting with ${CODE}=.`);
    // The code pairs a computer with the account it came from, and what the server answers is run here.
    requireSecretSafe(api.baseUrl);
    await confirm(args, `Your ${displayName} agent on ${api.baseUrl} will be able to run commands on ${hostname()} as ${userInfo().username}`);
    // The code is the credential: whoever is signed in here has no part in it.
    const res = await api.send("GET", p`/api/v1/computers/ssh/pairings/${code}/linux-helper`, { anonymous: true, accept: "text/plain" });
    const script = await res.text();
    let ran = await install(script);
    const kept = KEPT[ran.code ?? 0];
    if (kept) {
      if (args.has("yes")) throw new CliError(`${kept.is}. Run this without --yes to replace that connection.`, Exit.conflict);
      await ask(`${kept.is}. ${kept.replacing}`);
      ran = await install(script, true);
    }
    if (ran.code !== 0) throw new CliError(ran.why || "The helper did not connect.", Exit.error);
    // The installer said the rest, for whoever reads it. Whether it is online is the app's to say.
    if (json) print(json, { paired: true }, () => "");
  },
});
