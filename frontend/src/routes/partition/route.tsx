import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { partitionSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/partition")({
  validateSearch: partitionSearchSchema,
  component: lazyRouteComponent(() => import("../../pages/PartitionLayout")),
});
