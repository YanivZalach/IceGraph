import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { tableSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/table")({
  validateSearch: tableSearchSchema,
  component: lazyRouteComponent(() => import("../../pages/TableLayout")),
});
