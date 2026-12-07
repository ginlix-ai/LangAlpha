import { api } from '@/api/client';
import type { Brokerage } from '@/pages/ChatAgent/utils/api/brokerages';
import { readCatalogBindings, type CatalogServer } from '@/pages/ChatAgent/utils/api/mcp';

export async function getBrokerages(): Promise<Brokerage[]> {
  const { data } = await api.get<{ brokerages: Brokerage[] }>('/api/v1/mcp/brokerages');
  return data.brokerages ?? [];
}

/** Turn one on or off; the backend creates its catalog row the first time. */
export async function setBrokerageEnabled(
  name: string,
  enabled: boolean,
): Promise<CatalogServer> {
  const { data } = await api.patch<CatalogServer>(
    `/api/v1/mcp/brokerages/${name}/enabled`,
    { enabled },
  );
  return readCatalogBindings(data);
}
