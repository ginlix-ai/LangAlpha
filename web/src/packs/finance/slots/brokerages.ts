import type { BrokeragesPart } from '@/packs/slots/brokerages';

// Loaded when a call is made: a vendor's mark reads the icon path on surfaces
// that never list or write the registry.
const brokerageApi = () => import('../plugins/brokerageApi');

const brokerages: BrokeragesPart = {
  list: () => brokerageApi().then((api) => api.getBrokerages()),
  setEnabled: (name, enabled) => brokerageApi().then((api) => api.setBrokerageEnabled(name, enabled)),
  iconPath: (name) => `/api/v1/mcp/brokerages/${encodeURIComponent(name)}/icon`,
};

export default brokerages;
