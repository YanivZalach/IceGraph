import { queryOptions, type QueryClient } from "@tanstack/react-query";
import { fetchFromApi } from "../../../shared/lib/api";
import {
  LARGE_RESULT_META,
  trimUnobservedResults,
} from "../../../shared/lib/largeResults";
import {
  cleanupExpiredGraphCache,
  hasUsableGraphCacheEntry,
  markGraphCacheAccessed,
  parseGraphCacheRecord,
  readGraphCacheRecord,
  writeGraphCache,
  type GraphRequestParameters,
} from "./graphCache";
import { collectJob } from "./collectJob";
import {
  graphJobPollResponseSchema,
  graphMetadataFileSchema,
  type GraphData,
  type GraphStages,
} from "./graphSchemas";

const GRAPH_CACHE_READ_TIMEOUT_MS = 5000;
const requestedGraphRebuilds = new Set<string>();

export const readGraphRequest = (search: {
  table?: unknown;
  start_snapshot_id?: unknown;
  end_snapshot_id?: unknown;
}): GraphRequestParameters => ({
  tableName: typeof search.table === "string" ? search.table : "",
  startSnapshotId:
    typeof search.start_snapshot_id === "string"
      ? search.start_snapshot_id
      : "",
  endSnapshotId:
    typeof search.end_snapshot_id === "string" ? search.end_snapshot_id : "",
});

export const graphQueryKey = (parameters: GraphRequestParameters) =>
  [
    "graph",
    parameters.tableName,
    parameters.startSnapshotId,
    parameters.endSnapshotId,
  ] as const;

export const graphProgressQueryKey = (parameters: GraphRequestParameters) =>
  [...graphQueryKey(parameters), "progress"] as const;

export const graphCacheIssueQueryKey = (parameters: GraphRequestParameters) =>
  [...graphQueryKey(parameters), "cache-issue"] as const;

export const graphCacheIssueQueryOptions = (
  parameters: GraphRequestParameters,
) =>
  queryOptions({
    queryKey: graphCacheIssueQueryKey(parameters),
    queryFn: (): string | null => null,
    enabled: false,
  });

const describeError = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

export const graphProgressQueryOptions = (parameters: GraphRequestParameters) =>
  queryOptions({
    queryKey: graphProgressQueryKey(parameters),
    queryFn: (): GraphStages | null => null,
    enabled: false,
  });

const getGraphRequestKey = (parameters: GraphRequestParameters): string =>
  JSON.stringify(graphQueryKey(parameters));

export const requestGraphRebuild = (
  parameters: GraphRequestParameters,
): void => {
  requestedGraphRebuilds.add(getGraphRequestKey(parameters));
};

const shouldRebuildGraph = (parameters: GraphRequestParameters): boolean =>
  requestedGraphRebuilds.has(getGraphRequestKey(parameters));

const clearGraphRebuildRequest = (parameters: GraphRequestParameters): void => {
  requestedGraphRebuilds.delete(getGraphRequestKey(parameters));
};

const cleanupGraphCacheInBackground = (): void => {
  void cleanupExpiredGraphCache().catch((cacheError: unknown) => {
    console.warn("Failed to clean expired graph caches", cacheError);
  });
};

const withGraphCacheReadTimeout = async <Value>(
  read: Promise<Value>,
): Promise<Value> => {
  let timeoutId: number | undefined;

  try {
    return await Promise.race([
      read,
      new Promise<never>((_, reject) => {
        timeoutId = window.setTimeout(() => {
          reject(new Error("Graph cache read timed out"));
        }, GRAPH_CACHE_READ_TIMEOUT_MS);
      }),
    ]);
  } finally {
    window.clearTimeout(timeoutId);
  }
};

const fetchGraphMetadataFile = async (
  parameters: GraphRequestParameters,
  signal: AbortSignal,
): Promise<string> => {
  const searchParameters = new URLSearchParams();
  if (parameters.endSnapshotId !== "") {
    searchParameters.set("end_snapshot_id", parameters.endSnapshotId);
  }
  const queryString = searchParameters.toString();
  const response = await fetchFromApi(
    `/graph-metadata-file/${encodeURIComponent(parameters.tableName)}${queryString === "" ? "" : `?${queryString}`}`,
    graphMetadataFileSchema,
    { signal },
  );
  return response.metadata_file;
};

const restoreGraph = async (
  parameters: GraphRequestParameters,
  signal: AbortSignal,
): Promise<GraphData | undefined> => {
  const hasEntry = await withGraphCacheReadTimeout(
    hasUsableGraphCacheEntry(parameters),
  );
  signal.throwIfAborted();
  if (!hasEntry) return undefined;

  const [metadataFile, record] = await Promise.all([
    fetchGraphMetadataFile(parameters, signal),
    withGraphCacheReadTimeout(readGraphCacheRecord(parameters)),
  ]);
  signal.throwIfAborted();

  const cachedGraph = parseGraphCacheRecord(record, metadataFile);
  if (cachedGraph !== undefined) markGraphCacheAccessed(parameters);
  return cachedGraph;
};

const buildGraph = async (
  parameters: GraphRequestParameters,
  queryClient: QueryClient,
  signal: AbortSignal,
): Promise<GraphData> => {
  const formBody = new URLSearchParams({ table_name: parameters.tableName });
  if (parameters.startSnapshotId !== "") {
    formBody.set("start_snapshot_id", parameters.startSnapshotId);
  }
  if (parameters.endSnapshotId !== "") {
    formBody.set("end_snapshot_id", parameters.endSnapshotId);
  }

  const graph = await collectJob({
    path: "/graph-data",
    formBody,
    schema: graphJobPollResponseSchema,
    signal,
    onProgress: (stages) => {
      queryClient.setQueryData(graphProgressQueryKey(parameters), stages);
    },
  });

  queryClient.setQueryData(graphProgressQueryKey(parameters), null);
  void writeGraphCache(parameters, graph).catch((cacheError: unknown) => {
    console.warn("Failed to persist graph cache", cacheError);
  });
  clearGraphRebuildRequest(parameters);
  return graph;
};

const loadGraph = async (
  parameters: GraphRequestParameters,
  queryClient: QueryClient,
  signal: AbortSignal,
): Promise<GraphData> => {
  queryClient.setQueryData(graphProgressQueryKey(parameters), null);
  queryClient.setQueryData(graphCacheIssueQueryKey(parameters), null);

  if (!shouldRebuildGraph(parameters)) {
    try {
      const cachedGraph = await restoreGraph(parameters, signal);
      if (cachedGraph !== undefined) {
        cleanupGraphCacheInBackground();
        return cachedGraph;
      }
    } catch (cacheError) {
      if (signal.aborted) {
        throw new DOMException("Graph request aborted", "AbortError");
      }
      console.warn(
        "Graph cache validation failed, rebuilding graph",
        cacheError,
      );
      queryClient.setQueryData(
        graphCacheIssueQueryKey(parameters),
        describeError(cacheError),
      );
    }
  }

  cleanupGraphCacheInBackground();
  return buildGraph(parameters, queryClient, signal);
};

export const graphQueryOptions = (parameters: GraphRequestParameters) =>
  queryOptions({
    queryKey: graphQueryKey(parameters),
    queryFn: async ({ client, signal }) => {
      const graph = await loadGraph(parameters, client, signal);
      trimUnobservedResults(client);
      return graph;
    },
    meta: LARGE_RESULT_META,
    enabled: parameters.tableName !== "",
    gcTime: 30 * 60 * 1000,
    retry: false,
    staleTime: Number.POSITIVE_INFINITY,
  });
