import { print } from "../output.js";
import { type Command, command, WORKSPACE } from "./command.js";
import { resolveWorkspace } from "./workspaces.js";

interface Targets {
  text: string;
}

export const message: Command[] = [
  command({
    words: ["message", "targets"],
    summary: "list where send_message can reach people: this conversation, group chats and the chat apps",
    async run({ api, json }) {
      const res = await api.json<Targets>("GET", "/api/v1/message-targets");
      print(json, res, () => res.text);
    },
  }),
  command({
    words: ["message", "agents"],
    summary:
      "list where message_agent reaches: the user's bots by @handle, then the conversations this one started, the one that started it, and the rest by workspace",
    flags: {
      workspace: WORKSPACE,
      limit: { type: "int", value: "N", help: "at most this many conversations (default 20, at most 100)" },
      offset: { type: "int", value: "N", help: "skip the first N conversations, for the next page" },
    },
    async run({ api, args, json }) {
      const ref = args.str("workspace");
      const res = await api.json<Targets>("GET", "/api/v1/message-agents", {
        query: {
          workspace_id: ref ? await resolveWorkspace(api, ref) : undefined,
          limit: args.int("limit"),
          offset: args.int("offset"),
        },
      });
      print(json, res, () => res.text);
    },
  }),
];
