/** The price trigger as the server stores it (`PriceTriggerConfig`, src/packs/finance). */

export interface PriceCondition {
  type: 'price_above' | 'price_below' | 'pct_change_above' | 'pct_change_below';
  value: number;
  reference?: 'previous_close' | 'day_open';
}

export interface PriceTriggerConfig {
  symbol: string;
  market?: 'stock' | 'index';
  conditions: PriceCondition[];
  retrigger: {
    mode: 'one_shot' | 'recurring';
    cooldown_seconds?: number;
  };
}

/** The price trigger as the form edits it. Numbers a field may hold empty,
 *  the level and the cooldown, stay strings until the body reads them. */
export interface PriceFormFields {
  price_symbol: string;
  /** The saved symbol where the config itself calls it an index, which its
   *  name alone may not say (HSI). Not a field: the form only carries it. */
  price_index_symbol: string | null;
  price_condition_type: PriceCondition['type'];
  price_value: string;
  price_reference: NonNullable<PriceCondition['reference']>;
  price_retrigger_mode: PriceTriggerConfig['retrigger']['mode'];
  price_cooldown_minutes: string;
}
