import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useRpc, useSubscription } from "@getpaseo/plugin/client";
import {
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
  const cache = useQueryClient();
  const queryKey = ["order-up.fleet.live", hostId] as const;

  const stream = useSubscription(orderUpFleetStream, EMPTY_SUB_INPUT, (next: FleetSnapshot) => {
    cache.setQueryData(queryKey, next);
  });

  const needsFallback = stream.status === "error" || stream.status === "closed";

  const query = useQuery({
    queryKey,
    queryFn: () => readDigest({ hours: 24 }),
    enabled: needsFallback,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    refetchInterval: needsFallback ? 15_000 : false,
    retry: false,
  });

  return {
    data: query.data,
    isLoading: !query.data && (stream.status === "connecting" || query.isLoading),
    isError: needsFallback && query.isError,
    liveStream: stream.status === "live",
    streamStatus: stream.status,
    refetch: () => query.refetch(),
  };
}
