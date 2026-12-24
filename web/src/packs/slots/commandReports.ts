import type { CommandReportSource } from '@/types/api';
import type { PackCommandReportProvenance } from '../wire';

/**
 * What a pack reads off a background command's report, from
 * `src/packs/<name>/slots/commandReports.ts`: the fields its row's provenance
 * keeps for the pack's blocks to draw. Read where the stream and a replay
 * build that row, so it imports nothing the transcript draws.
 */
export interface CommandReportsPart {
  /** The report's fields the row keeps, written after base's own; none when it carries nothing for the pack. */
  fields(source: CommandReportSource): PackCommandReportProvenance;
}
