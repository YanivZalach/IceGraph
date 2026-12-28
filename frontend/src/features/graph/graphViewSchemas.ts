import { z } from "zod";

export const readableMetricsSchema = z.record(
  z.string(),
  z.looseObject({ field_type: z.string() }),
);
