import type { CommandReportsPart } from '@/packs/slots/commandReports';

const commandReports: CommandReportsPart = {
  // None published reads as a report without the key.
  fields: (source) => (source.chart_layers?.length ? { chartLayers: source.chart_layers } : {}),
};

export default commandReports;
