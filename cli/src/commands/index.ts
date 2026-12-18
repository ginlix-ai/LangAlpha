import { adminCatalog } from "./adminCatalog.js";
import { apps } from "./apps.js";
import { auth } from "./auth.js";
import { automations } from "./automations.js";
import { catalog } from "./catalog.js";
import type { Command } from "./command.js";
import { computers } from "./computers.js";
import { drive } from "./drive.js";
import { groups } from "./groups.js";
import { knowledge } from "./knowledge.js";
import { driveMemo } from "./driveMemo.js";
import { layouts } from "../packs/finance/layouts.js";
import { models } from "./models.js";
import { skills } from "./skills.js";
import { threads } from "./threads.js";
import { vault } from "./vault.js";
import { workspaces } from "./workspaces.js";

export const COMMANDS: readonly Command[] = [...auth, ...computers, ...workspaces, ...threads, ...automations, ...drive, ...driveMemo, ...knowledge, ...catalog, ...skills, ...vault, ...groups, ...layouts, ...models, ...apps, ...adminCatalog];
