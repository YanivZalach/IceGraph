import type { z } from "zod";
import { fetchFromApi } from "../../../shared/lib/api";
import {
  graphJobSubmissionSchema,
  type GraphProgress,
  type GraphStages,
} from "./graphSchemas";

// Short jobs finish early, so the first waits are shorter than the steady one.
const EARLY_POLL_DELAYS_MS = [200, 300, 450];
const POLL_INTERVAL_MS = 700;

interface CollectJobOptions<Result> {
  path: string;
  formBody: URLSearchParams;
  schema: z.ZodType<Result | GraphProgress>;
  signal: AbortSignal;
  onProgress: (stages: GraphStages | null) => void;
}

const createAbortError = (): DOMException =>
  new DOMException("Job request aborted", "AbortError");

const waitForNextPoll = (delay: number, signal: AbortSignal): Promise<void> =>
  new Promise((resolve, reject) => {
    const handleAbort = () => {
      window.clearTimeout(timeoutId);
      reject(createAbortError());
    };
    const timeoutId = window.setTimeout(() => {
      signal.removeEventListener("abort", handleAbort);
      resolve();
    }, delay);
    signal.addEventListener("abort", handleAbort, { once: true });
  });

export const collectJob = async <Result extends { nodes: unknown }>({
  path,
  formBody,
  schema,
  signal,
  onProgress,
}: CollectJobOptions<Result>): Promise<Result> => {
  const submittedJob = await fetchFromApi(path, graphJobSubmissionSchema, {
    formBody,
    method: "POST",
    signal,
  });

  for (let pollCount = 0; !signal.aborted; pollCount += 1) {
    const jobResult = await fetchFromApi(
      `${path}/${encodeURIComponent(submittedJob.key)}`,
      schema,
      {
        headers: {
          "X-IceGraph-Job-Token": submittedJob["X-IceGraph-Job-Token"],
        },
        signal,
      },
    );

    if ("nodes" in jobResult) return jobResult;

    onProgress(jobResult.stages ?? null);
    await waitForNextPoll(
      EARLY_POLL_DELAYS_MS[pollCount] ?? POLL_INTERVAL_MS,
      signal,
    );
  }

  throw createAbortError();
};
