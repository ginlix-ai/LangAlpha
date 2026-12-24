import type { Readable } from "node:stream";
import { CliError, connectionFailure, Exit, usage } from "../errors.js";
import { printable } from "../output.js";
import { type Command, command } from "./command.js";

/** The most of its stdin a command sends, 64 KB. */
export const MAX_STDIN_BYTES = 64 * 1024;

/** The word that tells a command to read its stdin. */
const STDIN_WORD = "-";

interface Output {
  exit_code: number;
  stdout: string;
  stderr: string;
}

/** ``input`` whole, as text, refused past ``max`` bytes rather than cut short. */
export async function readCapped(input: Readable, max: number): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of input) {
    const bytes = typeof chunk === "string" ? Buffer.from(chunk) : (chunk as Buffer);
    size += bytes.length;
    if (size > max) throw usage(`stdin is over ${max / 1024} KB`);
    chunks.push(bytes);
  }
  return Buffer.concat(chunks).toString("utf8");
}

/** What a command that may have run is told, as the server words it. A retry
 *  is a new call, which the messaging service cannot tell from the first. */
const UNKNOWN = "Whether the command took effect is unknown. Do not run it again; tell the user it couldn't be confirmed.";

/** Node's codes for a server certificate it refused, checked in the handshake
 *  before the connection is handed over to send on. Any other TLS failure,
 *  an ``ERR_SSL_*`` alert or a renegotiation refused, can come after the
 *  request went out, as a server refusing this end's certificate under TLS
 *  1.3 does, so it is not here. */
const CERTIFICATE_REFUSED = [
  "UNABLE_TO_GET_ISSUER_CERT",
  "UNABLE_TO_GET_CRL",
  "UNABLE_TO_DECRYPT_CERT_SIGNATURE",
  "UNABLE_TO_DECRYPT_CRL_SIGNATURE",
  "UNABLE_TO_DECODE_ISSUER_PUBLIC_KEY",
  "CERT_SIGNATURE_FAILURE",
  "CRL_SIGNATURE_FAILURE",
  "CERT_NOT_YET_VALID",
  "CERT_HAS_EXPIRED",
  "CRL_NOT_YET_VALID",
  "CRL_HAS_EXPIRED",
  "ERROR_IN_CERT_NOT_BEFORE_FIELD",
  "ERROR_IN_CERT_NOT_AFTER_FIELD",
  "ERROR_IN_CRL_LAST_UPDATE_FIELD",
  "ERROR_IN_CRL_NEXT_UPDATE_FIELD",
  "DEPTH_ZERO_SELF_SIGNED_CERT",
  "SELF_SIGNED_CERT_IN_CHAIN",
  "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
  "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
  "CERT_CHAIN_TOO_LONG",
  "CERT_REVOKED",
  "INVALID_CA",
  "PATH_LENGTH_EXCEEDED",
  "INVALID_PURPOSE",
  "CERT_UNTRUSTED",
  "CERT_REJECTED",
  "HOSTNAME_MISMATCH",
  "ERR_TLS_CERT_ALTNAME_INVALID",
];

/** Connection failures that come before a byte of the request is sent: no
 *  address, no route, refused, or a server certificate this end refused. */
const BEFORE_SENDING = new Set([
  "ECONNREFUSED",
  "ENOTFOUND",
  "EAI_AGAIN",
  "EAI_FAIL",
  "EAI_NONAME",
  "ENETUNREACH",
  "ENETDOWN",
  "EHOSTUNREACH",
  "EHOSTDOWN",
  "EADDRNOTAVAIL",
  "UND_ERR_CONNECT_TIMEOUT",
  ...CERTIFICATE_REFUSED,
]);

/** The error codes under ``e``: its causes', and each of an AggregateError's. */
function codes(e: unknown, seen = new Set<unknown>()): string[] {
  if (!(e instanceof Error) || seen.has(e)) return [];
  seen.add(e);
  const own = (e as { code?: unknown }).code;
  const inner = e instanceof AggregateError ? e.errors.flatMap((x) => codes(x, seen)) : [];
  return [...(typeof own === "string" ? [own] : []), ...codes(e.cause, seen), ...inner];
}

/** Whether a connection that failed failed before sending: only when every
 *  code it names says so. One that names none may have sent. */
function failedBeforeSending(e: CliError): boolean {
  const found = codes(e.cause);
  return found.length > 0 && found.every((c) => BEFORE_SENDING.has(c));
}

function unknown(why: string): CliError {
  return new CliError(`${why.replace(/\.$/, "")}. ${UNKNOWN}`, Exit.error);
}

/** ``e``, a failed send, as this command reports it: one after the request
 *  may have reached the server (a connection lost, a timeout, a 5xx that is
 *  no refusal the server names, an answer cut short) has an unknown outcome;
 *  one before sending, or a 4xx, ran nothing and stays as it is. */
export function outcomeOf(e: unknown): unknown {
  if (!(e instanceof CliError)) return unknown(`The server's answer was cut short (${e instanceof Error ? e.message : String(e)})`);
  if (e.reason === "unreachable") {
    return failedBeforeSending(e) ? e : unknown(`The connection to the server failed (${connectionFailure(e.cause)})`);
  }
  if (e.status !== undefined && e.status >= 500 && e.reason === undefined) {
    return unknown(`The server failed (HTTP ${e.status})`);
  }
  return e;
}

function parsed(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

function isOutput(body: unknown): body is Output {
  if (!body || typeof body !== "object") return false;
  const { exit_code, stdout, stderr } = body as Record<string, unknown>;
  return Number.isInteger(exit_code) && typeof stdout === "string" && typeof stderr === "string";
}

/** The messaging apps whose commands the agent can run, one ``la <app>``
 *  each. Adding an app is one entry here: the server passes any app's words
 *  on, and the messaging service answers one it has no commands for. */
export const APPS = ["slack", "feishu"] as const;

export type App = (typeof APPS)[number];

/** ``la <app>``: acts in that app, in the chat the agent's turn came from. Its
 *  commands, help and output are the messaging service's, so its words go
 *  there unread, and it is kept out of the command list: the agent learns of
 *  it only where it applies. */
function appCommand(app: App): Command {
  return command({
    words: [app],
    summary: `act in ${app}, in the chat this conversation came from`,
    hidden: true,
    passthrough: true,
    async run({ api, argv = [] }) {
      // Read only when asked: an agent's command may hold a pipe open on stdin.
      const stdin = argv.includes(STDIN_WORD) ? await readCapped(process.stdin, MAX_STDIN_BYTES) : null;
      let text: string;
      try {
        const res = await api.send("POST", `/api/v1/apps/${app}/cli`, { body: { argv, stdin } });
        text = await res.text();
      } catch (e) {
        throw outcomeOf(e);
      }
      const body = parsed(text);
      if (!isOutput(body)) throw unknown("The server sent an answer that could not be read");
      if (body.stdout) process.stdout.write(printable(body.stdout));
      if (body.stderr) process.stderr.write(printable(body.stderr));
      return body.exit_code;
    },
  });
}

export const apps: Command[] = APPS.map(appCommand);
