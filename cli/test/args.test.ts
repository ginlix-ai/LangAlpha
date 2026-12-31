import { describe, expect, it, vi } from "vitest";
import { type Flags, parse } from "../src/args.js";
import { bind, parseFor, select } from "../src/commands/command.js";
import { sameSize, sizeSpec, sshTarget } from "../src/commands/computers.js";
import { COMMANDS } from "../src/commands/index.js";

const FLAGS: Flags = {
  workspace: { type: "string", short: "w" },
  wait: { type: "bool" },
  model: { type: "string" },
  limit: { type: "int" },
};

describe("parse", () => {
  it("keeps a message after a boolean flag as an operand", () => {
    const p = parse(["-w", "home", "--wait", "what moved", "--model=x"], FLAGS);
    expect(p.operands).toEqual(["what moved"]);
    expect(p.values.get("workspace")).toBe("home");
    expect(p.values.get("wait")).toBe(true);
    expect(p.values.get("model")).toBe("x");
  });

  it("takes everything after -- as operands", () => {
    expect(parse(["t", "--", "--json"], FLAGS).operands).toEqual(["t", "--json"]);
  });

  it("refuses a valued flag with no value", () => {
    expect(() => parse(["-w"], FLAGS)).toThrow(/needs a value/);
  });

  it("refuses a flag it was not given, rather than letting it swallow a word", () => {
    expect(() => parse(["--detatch", "hello"], FLAGS)).toThrow(/Unknown option --detatch/);
    expect(() => parse(["-x"], FLAGS)).toThrow(/Unknown option -x/);
    expect(() => parse(["--toString"], FLAGS)).toThrow(/Unknown option/);
  });

  it("refuses a number flag that is not a whole number", () => {
    expect(() => parse(["--limit", "ten"], FLAGS)).toThrow(/whole number/);
    expect(parse(["--limit", "10"], FLAGS).values.get("limit")).toBe(10);
  });
});

describe("a command's spec", () => {
  const run = (...argv: string[]) => {
    const { command, rest } = select(COMMANDS, argv);
    if (!command) throw new Error("no command");
    return bind(command, parseFor(command, rest));
  };

  it("accepts only the flags its command declares", () => {
    expect(() => run("threads", "send", "t1", "--detatch", "hi")).toThrow(/Unknown option --detatch/);
    expect(() => run("threads", "list", "--wait")).toThrow(/Unknown option --wait/);
    expect(run("threads", "send", "t1", "--detach", "what", "moved").op("message")).toBe("what moved");
  });

  it("refuses --wait with --detach before any command runs", () => {
    for (const argv of [
      ["threads", "new", "hi", "-w", "home", "--wait", "--detach"],
      ["threads", "retry", "t1", "-m", "m", "--detach", "--wait"],
      ["threads", "approve", "t1", "--wait", "--detach"],
      ["threads", "reject", "t1", "--wait", "--detach"],
      ["threads", "send", "t1", "--wait", "--detach", "hi"],
    ]) {
      expect(() => run(...argv)).toThrow(/Pass --wait or --detach, not both/);
    }
    expect(run("threads", "send", "t1", "--wait", "hi").has("wait")).toBe(true);
  });

  it("takes global options before the command words", () => {
    expect(run("--server", "http://x", "threads", "show", "t1").str("server")).toBe("http://x");
  });

  it("asks for what is required and refuses what is extra", () => {
    expect(() => run("threads", "new", "hi")).toThrow(/Missing -w WS/);
    expect(() => run("threads", "send", "t1")).toThrow(/Missing <message>/);
    expect(() => run("threads", "show", "t1", "t2")).toThrow(/Unexpected argument "t2"/);
  });
});

describe("sizeSpec", () => {
  it("reads CPU, memory and disk in that order, and nothing else", () => {
    expect(sizeSpec("4/6/30")).toEqual({ cpu: 4, memory_gib: 6, disk_gib: 30 });
    for (const bad of ["4/6", "4c6g", "4/6/30gb"]) expect(() => sizeSpec(bad)).toThrow(/--size/);
  });

  it("tells a server that did not take it", () => {
    const asked = sizeSpec("4/6/30");
    expect(sameSize({ ...asked }, asked)).toBe(true);
    for (const got of [{ ...asked, cpu: 1 }, null, undefined]) expect(sameSize(got, asked)).toBe(false);
  });
});

describe("sshTarget", () => {
  it("reads user, host and port", () => {
    expect(sshTarget("ana@box.lan")).toEqual({ username: "ana", host: "box.lan", port: 22 });
    expect(sshTarget("ana@10.0.0.2:2222")).toEqual({ username: "ana", host: "10.0.0.2", port: 2222 });
    expect(sshTarget("ana@[::1]:22")).toEqual({ username: "ana", host: "::1", port: 22 });
  });

  it("refuses a target with no user", () => {
    expect(() => sshTarget("box.lan")).toThrow(/user@host/);
  });
});

describe("the name hints use", () => {
  const load = async (name: string | undefined, npm = "") => {
    vi.resetModules();
    vi.stubEnv("LANGALPHA_CLI_NAME", name ?? "");
    vi.stubEnv("npm_command", npm);
    return (await import("../src/name.js")).CLI_NAME;
  };

  it("is la only when la is what ran, since a shell may alias la to ls", async () => {
    expect(await load("la")).toBe("la");
    expect(await load("langalpha")).toBe("langalpha");
    expect(await load(undefined)).toBe("langalpha");
    // npx leaves neither name on the PATH.
    expect(await load(undefined, "exec")).toBe("npx langalpha");
    vi.unstubAllEnvs();
  });

  it("heads the help, which says what la is only to who did not type it", async () => {
    const help = async (name: string) => {
      await load(name);
      return (await import("../src/help.js")).help();
    };
    const short = await help("la");
    expect(short).toMatch(/^la \S+: LangAlpha from the command line\n/);
    expect(short).not.toContain("short name");
    const long = await help("langalpha");
    expect(long).toMatch(/^langalpha \S+: LangAlpha from the command line\n/);
    expect(long).toContain("la is the short name");
    vi.unstubAllEnvs();
  });
});

describe("the product a job names", () => {
  const load = async (product: string) => {
    vi.resetModules();
    vi.stubEnv("LANGALPHA_PRODUCT_NAME", product);
    return import("../src/name.js");
  };

  it("is the name shown, unless it is blank or holds a control character", async () => {
    expect((await load(" Acme's Lab é ")).displayName).toBe("Acme's Lab é");
    for (const unusable of ["", "  ", "Acme\u001b[2J", "Acme\nLab"]) {
      expect((await load(unusable)).displayName).toBe("LangAlpha");
    }
    vi.unstubAllEnvs();
  });

  it("changes no program, variable or server", async () => {
    const { displayName: _, ...stock } = await load("");
    const { displayName, ...named } = await load("Acme");
    expect(displayName).toBe("Acme");
    expect(named).toEqual(stock);
    vi.unstubAllEnvs();
  });
});
