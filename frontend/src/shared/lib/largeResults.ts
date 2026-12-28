import type { QueryClient } from "@tanstack/react-query";

const MAX_UNOBSERVED_RESULTS = 2;

export const LARGE_RESULT_META = { isLargeResult: true } as const;

export const trimUnobservedResults = (client: QueryClient): void => {
  const queryCache = client.getQueryCache();
  const unobserved = queryCache
    .findAll({
      fetchStatus: "idle",
      predicate: (query) =>
        query.meta?.isLargeResult === true && query.getObserversCount() === 0,
    })
    .sort(
      (first, second) => second.state.dataUpdatedAt - first.state.dataUpdatedAt,
    );
  for (const query of unobserved.slice(MAX_UNOBSERVED_RESULTS)) {
    queryCache.remove(query);
  }
};
