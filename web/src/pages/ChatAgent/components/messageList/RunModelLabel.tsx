import { createContext, useContext, type ReactNode } from 'react';
import { MarkedModelName } from '@/components/model/ModelMark';
import { useModelMetadata } from '@/hooks/useModelName';
import type { TurnModel } from '@/types/chat';
import { useModelLook } from './runModelLook';

const Catalog = createContext<ReturnType<typeof useModelMetadata>>(undefined);

/** Subscribe once per transcript, even when hundreds of replies name a model. */
export function RunModelCatalog({ children }: { children: ReactNode }) {
  const metadata = useModelMetadata();
  return <Catalog value={metadata}>{children}</Catalog>;
}

/** A sidebar card lives outside the transcript's catalog provider. */
export default function ThreadModelLabel({ id }: { id: string }) {
  return <RunModelCatalog><RunModelLabel model={{ id }} compact /></RunModelCatalog>;
}

/** The hover card and phone share the short name beside its provider mark. */
export function RunModelLabel({ model, compact }: { model: TurnModel; compact: boolean }) {
  const { name, provider, effort } = useModelLook(model, useContext(Catalog));
  return compact ? (
    <MarkedModelName name={name} provider={provider} nameClassName="min-w-0 truncate" short wholeOnHover />
  ) : (
    <span className="[overflow-wrap:anywhere]">{effort ? `${name} · ${effort}` : name}</span>
  );
}
