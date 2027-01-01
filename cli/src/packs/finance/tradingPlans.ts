import { ENV } from "../../name.js";
import { print } from "../../output.js";
import { type Command, command } from "../../commands/command.js";

interface Plan {
  plan_id: string;
  name: string;
  status: string;
  expired: boolean;
  /** The limits and what is left of them, worded by the server. */
  summary: string;
}

export const tradingPlans: Command[] = [
  command({
    words: ["trading-plans", "list"],
    summary: "trading plans the user approved, and what is left of each",
    flags: { all: { type: "bool", help: "also the ones that ended or were never approved" } },
    async run({ api, args, json }) {
      const { items } = await api.json<{ items: Plan[] }>("GET", "/api/v1/users/me/trading-plans", {
        query: { show: args.has("all") ? "all" : undefined },
      });
      print(json, items, () =>
        items.map((plan) => `${plan.name} (${plan.expired ? "expired" : plan.status}, plan_id ${plan.plan_id}): ${plan.summary}`).join("\n") || "(none)");
    },
  }),
];

// As for `layouts`: advertised in a computer only where the finance pack runs.
if (process.env[ENV.tokenFile] && !process.env.LANGALPHA_MARKET_LAYOUTS) {
  for (const command of tradingPlans) command.hidden = true;
}
