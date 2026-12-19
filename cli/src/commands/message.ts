import { print } from "../output.js";
import { type Command, command } from "./command.js";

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
];
