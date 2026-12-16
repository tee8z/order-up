import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useRpc, useSubscription } from "@getpaseo/plugin/client";
import {
  orderUpBuilderBoard,
  orderUpBuilderStream,
  type BuilderSummary,
} from "../shared/builder-board";

const EMPTY_SUB_INPUT = {} as const;

export type LiveBuilderResult = {
  data: BuilderSummary | undefined;
  isLoading: boolean;
  isError: boolean;
  liveStream: boolean;
  streamStatus: "connecting" | "live" | "closed" | "error";
  refetch: () => Promise<unknown>;
};

/**
 * Shared SSE-first builder subscription hook for every Paseo plugin surface.
 *
 * Streams `BuilderSummary` updates directly over `orderUpBuilderStream` (which is
 * backed by the builder's `/api/events` JSON SSE endpoint via a single multiplexed
 * upstream connection on the plugin host). Only falls back to `orderUpBuilderBoard`
 * RPC reads if the subscription itself closes or errors.
 */
export function useBuilderLive(
  hostId: string,
  onUpdate?: (next: BuilderSummary) => void,
): LiveBuilderResult {
  const readBuilder = useRpc(orderUpBuilderBoard);
  const cache = useQueryClient();
  const queryKey = ["order-up.builder", hostId] as const;

  const stream = useSubscription(orderUpBuilderStream, EMPTY_SUB_INPUT, (next: BuilderSummary) => {
    // A fallback read started before reconnect must not replace a newer frame.
    void cache.cancelQueries({ queryKey, exact: true });
    cache.setQueryData(queryKey, next);
    onUpdate?.(next);
  });

  const needsFallback = stream.status === "error" || stream.status === "closed";

  const query = useQuery({
    queryKey,
    queryFn: () => readBuilder({}),
    enabled: needsFallback,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    refetchInterval: needsFallback ? 10000 : false,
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
