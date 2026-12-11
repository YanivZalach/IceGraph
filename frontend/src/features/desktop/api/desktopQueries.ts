import { queryOptions } from "@tanstack/react-query";
import { z } from "zod";
import { ApiError, fetchFromApi } from "../../../shared/lib/api";

const desktopVariableSchema = z.object({
  key: z.string(),
  value: z.string(),
});

export type DesktopVariable = z.infer<typeof desktopVariableSchema>;

const desktopSettingsSchema = z.object({
  configured: z.boolean(),
  error: z.string().nullable(),
  variables: z.array(desktopVariableSchema),
  config_file: z.string(),
  started_at: z.string(),
});

export type DesktopSettings = z.infer<typeof desktopSettingsSchema>;

const restartingSchema = z.object({ restarting: z.literal(true) });

const NOT_DESKTOP_STATUS = 404;

// The settings endpoint exists only in the desktop app, so a 404 means IceGraph runs as a server.
const fetchDesktopSettings = async (
  signal: AbortSignal,
): Promise<DesktopSettings | null> => {
  try {
    return await fetchFromApi("/desktop/settings", desktopSettingsSchema, {
      signal,
    });
  } catch (error) {
    if (error instanceof ApiError && error.status === NOT_DESKTOP_STATUS) {
      return null;
    }
    throw error;
  }
};

export const desktopSettingsQueryOptions = (restartingFrom?: string) =>
  queryOptions({
    queryKey: ["desktop", "settings"],
    queryFn: ({ signal }) => fetchDesktopSettings(signal),
    staleTime: Infinity,
    retry: restartingFrom === undefined ? 3 : false,
    refetchInterval: (query) =>
      restartingFrom !== undefined &&
      query.state.data?.started_at === restartingFrom
        ? 1000
        : false,
  });

export const saveDesktopVariables = async (
  variables: DesktopVariable[],
): Promise<void> => {
  await fetchFromApi("/desktop/settings", restartingSchema, {
    method: "POST",
    jsonBody: { variables },
  });
};

const emptyResponseSchema = z.null();

export const sendPageHeartbeat = async (pageId: string): Promise<void> => {
  await fetchFromApi(
    `/desktop/pages/${pageId}/heartbeat`,
    emptyResponseSchema,
    { method: "POST" },
  );
};

export const sendPageClosed = async (pageId: string): Promise<void> => {
  await fetchFromApi(`/desktop/pages/${pageId}/close`, emptyResponseSchema, {
    method: "POST",
    keepalive: true,
  });
};
