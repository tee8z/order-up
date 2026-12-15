import { useQuery } from "@tanstack/react-query";
import { useRpc } from "@getpaseo/plugin/client";
import { orderUpHostInfo, type HostInfo } from "../shared/host";

/**
 * Reads this host's configured display alias and optional public web/board URLs.
 * Cached per Paseo host ID and shared across sidebar rows, screens, and sidebar views.
 */
export function useHostInfo(hostId: string) {
  const readHost = useRpc(orderUpHostInfo);
  return useQuery<HostInfo>({
    queryKey: ["order-up.host", hostId],
    queryFn: () => readHost({}),
    staleTime: 60_000,
    retry: 1,
  });
}
