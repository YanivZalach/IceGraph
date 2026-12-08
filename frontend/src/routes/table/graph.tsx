import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { graphSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/table/graph")({
  validateSearch: graphSearchSchema,
  component: lazyRouteComponent(() => import("../../pages/GraphPage")),
});
