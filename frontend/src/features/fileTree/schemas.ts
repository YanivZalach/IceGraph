import { z } from "zod";
import { icebergIntegerSchema } from "../table/api/metadataSchemas";

const readableColumnMetricsSchema = z
  .object({
    source_id: z.union([z.string(), z.number()]),
    field_type: z.string(),
    column_size_in_bytes: z.string().nullish(),
    value_count: icebergIntegerSchema.nullish(),
    null_value_count: icebergIntegerSchema.nullish(),
    nan_value_count: icebergIntegerSchema.nullish(),
    lower_bound: z.unknown().optional(),
    upper_bound: z.unknown().optional(),
  })
  .catchall(z.unknown());

export const readableMetricsSchema = z.record(
  z.string(),
  readableColumnMetricsSchema,
);
