import { queryOptions, type QueryClient } from "@tanstack/react-query";
import {
  LARGE_RESULT_META,
  trimUnobservedResults,
} from "../../../shared/lib/largeResults";
import { collectJob } from "../../table/api/collectJob";
import type { GraphStages } from "../../table/api/graphSchemas";
import type { PartitionFilterValue } from "../partitionFilters";
import {
  partitionFilesPollResponseSchema,
  type PartitionFiles,
} from "./partitionFilesSchemas";

export interface PartitionFilesRequest {
  tableName: string;
  snapshotId: string | null;
  filters: PartitionFilterValue[];
}

const partitionFilesQueryKey = (request: PartitionFilesRequest) =>
  [
    "partition-files",
    request.tableName,
    request.snapshotId,
    [...request.filters]
      .sort((first, second) => first.name.localeCompare(second.name))
      .map(({ name, value }) => [name, value]),
  ] as const;

const partitionFilesProgressQueryKey = (request: PartitionFilesRequest) =>
  [...partitionFilesQueryKey(request), "progress"] as const;

export const partitionFilesProgressQueryOptions = (
  request: PartitionFilesRequest,
) =>
  queryOptions({
    queryKey: partitionFilesProgressQueryKey(request),
    queryFn: (): GraphStages | null => null,
    enabled: false,
  });

const loadPartitionFiles = async (
  request: PartitionFilesRequest,
  queryClient: QueryClient,
  signal: AbortSignal,
): Promise<PartitionFiles> => {
  const progressKey = partitionFilesProgressQueryKey(request);
  queryClient.setQueryData(progressKey, null);
  const formBody = new URLSearchParams({
    table_name: request.tableName,
    filters: JSON.stringify(
      Object.fromEntries(
        request.filters.map(({ name, value }) => [name, value]),
      ),
    ),
  });
  if (request.snapshotId !== null)
    formBody.set("snapshot_id", request.snapshotId);
  const partitionFiles = await collectJob({
    path: "/partition-files",
    formBody,
    schema: partitionFilesPollResponseSchema,
    signal,
    onProgress: (stages) => {
      queryClient.setQueryData(progressKey, stages);
    },
  });
  queryClient.setQueryData(progressKey, null);
  return partitionFiles;
};

export const partitionFilesQueryOptions = (request: PartitionFilesRequest) =>
  queryOptions({
    queryKey: partitionFilesQueryKey(request),
    queryFn: async ({ client, signal }) => {
      const partitionFiles = await loadPartitionFiles(request, client, signal);
      trimUnobservedResults(client);
      return partitionFiles;
    },
    meta: LARGE_RESULT_META,
    enabled: request.tableName !== "" && request.filters.length > 0,
    gcTime: 30 * 60 * 1000,
    retry: false,
    staleTime: Number.POSITIVE_INFINITY,
  });
