import type { ComponentType } from 'react';
import type { QueryClient } from '@tanstack/react-query';

/** A call's parameters as the page sent them, unchecked. */
export type BridgeParams = Record<string, unknown>;

/** One read as the bridge runs it: checked, then read. Throws `BadRequest` for parameters it refuses. */
export type BridgeRead = (params: BridgeParams, queryClient: QueryClient) => Promise<unknown>;

/** A method answered once per `req`. */
export interface ReadEntry {
  /** The scope that gates it. */
  scope: string;
  kind: 'read';
  run: BridgeRead;
}

/** What a stream's pump is given: the frame's subscriptions to its method, and the way to answer one. */
export interface StreamPumpProps<A> {
  /** By subscription id, each with its checked arguments. */
  subs: ReadonlyMap<string, A>;
  /** Sends one event to the subscription with that id, whole. */
  onEvent: (id: string, data: unknown) => void;
}

/**
 * A method held open by a `sub`: its arguments, checked; what it answers
 * with as it starts; and the pump, mounted while the frame holds one or more
 * subscriptions to it, that sends each one's events as they come.
 */
export interface StreamEntry<A> {
  scope: string;
  kind: 'stream';
  parse(params: BridgeParams): A;
  first(args: A, queryClient: QueryClient): Promise<unknown>;
  Pump: ComponentType<StreamPumpProps<A>>;
}

/** A method as the bridge holds it: a stream's arguments are its own, carried from `parse` to `first` and the pump. */
export type MethodEntry = ReadEntry | StreamEntry<unknown>;

/**
 * The methods a pack adds to the app bridge, from
 * `src/packs/<name>/slots/bridge.ts`, by the name a page calls, each gated
 * on a scope base or a selected pack declares (`bridgeProtocol`).
 */
export interface BridgePart {
  methods?: Readonly<Record<string, MethodEntry>>;
}
