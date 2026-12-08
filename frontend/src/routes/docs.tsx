import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { docsSearchSchema } from "../shared/lib/searchParams";

export const Route = createFileRoute("/docs")({
  validateSearch: docsSearchSchema,
  component: lazyRouteComponent(() => import("../pages/DocsPage")),
});
