import { createFileRoute, lazyRouteComponent } from "@tanstack/react-router";
import { fileTreeSearchSchema } from "../../shared/lib/searchParams";

export const Route = createFileRoute("/table/filetree")({
  validateSearch: fileTreeSearchSchema,
  component: lazyRouteComponent(() => import("../../pages/FileTreePage")),
});
