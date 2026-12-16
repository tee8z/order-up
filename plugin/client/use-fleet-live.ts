import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useRpc, useSubscription } from "@getpaseo/plugin/client";
import {
  FLEET_TODAY_HOURS,
  orderUpFleetDigest,
  orderUpFleetStream,
  type FleetSnapshot,
} from "../shared/fleet";

const EMPTY_SUB_INPUT = {} as const;

export type LiveFleetResult = {
  data: FleetSnapshot | undefined;
  isLoading: boolean;
  isError: boolean;
  liveStream: boolean;
  streamStatus: "connecting" | "live" | "closed" | "error";
  refetch: () => Promise<unknown>;
};

/**
 * SSE-first live Fleet subscription hook.
 *
 * Mount ONLY inside `<FleetView>` (when `hostInfo.fleetEnabled` is true) so
 * standalone hosts without `--fleet-url` make zero Fleet network calls.
 */
export function useFleetLive(hostId: string): LiveFleetResult {
  const readDigest = useRpc(orderUpFleetDigest);
  // Stream snapshots belong only to this mounted viewer. Keep polling data
  // separate so a delayed HTTP reply can never overwrite a newer stream event.
  const [snapshot, setSnapshot] = useState<FleetSnapshot>();
  const stream = useSubscription(orderUpFleetStream, EMPTY_SUB_INPUT, (next: FleetSnapshot) => setSnapshot(next));
  const needsFallback = stream.status === "error" || stream.status === "closed";
  useEffect(() => {
    if (needsFallback) setSnapshot(undefined);
  }, [needsFallback]);

  const query = useQuery({
    queryKey: ["order-up.fleet.fallback", hostId, needsFallback],
    queryFn: () => readDigest({ hours: FLEET_TODAY_HOURS }),
    enabled: needsFallback,
    gcTime: 0,
    refetchInterval: needsFallback ? 15_000 : false,
    retry: false,
  });

  const data = needsFallback ? (query.isError ? undefined : query.data) : snapshot;
  return {
    data,
    isLoading: !data && (!needsFallback || query.isLoading),
    isError: needsFallback && query.isError,
    liveStream: stream.status === "live" && !data?.polling,
    streamStatus: stream.status,
    refetch: () => query.refetch(),
  };
}
