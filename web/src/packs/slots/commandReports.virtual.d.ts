// A script file, not a module, like shell.virtual.d.ts beside it.
declare module 'virtual:packs/commandReports' {
  import type { PackEntry } from '@/packs/types';
  import type { CommandReportsPart } from '@/packs/slots/commandReports';

  const parts: readonly PackEntry<CommandReportsPart>[];
  export default parts;
}
