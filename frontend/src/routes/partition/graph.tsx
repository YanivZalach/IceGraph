import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { partitionGraphSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/partition/graph")({
  validateSearch: partitionGraphSearchSchema,
  component: lazyRouteComponent(() => import("../../pages/PartitionGraphPage")),
});
