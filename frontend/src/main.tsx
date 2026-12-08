import { StrictMode } from "react";
import ReactDOM from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider, createRouter } from "@tanstack/react-router";
import { env } from "./shared/lib/env";
import { parseSearch, stringifySearch } from "./shared/lib/searchParams";
import { routeTree } from "./routeTree.gen";
import PageLoader from "./components/PageLoader";
import "./index.css";

const router = createRouter({
  routeTree,
  basepath: env.basePath || "/",
  parseSearch,
  stringifySearch,
  defaultNotFoundComponent: () => null,
  defaultPreload: "intent",
  defaultPendingComponent: PageLoader,
  defaultPendingMs: 150,
  defaultPendingMinMs: 200,
});

const tableRouteIds = [
  "/table",
  "/table/timeline",
  "/table/metadata",
  "/table/filetree",
  "/table/graph",
] as const;

// Fetch the table views' code in the background so their first open does not wait for it.
const preloadTableRoutes = (): void => {
  for (const routeId of tableRouteIds) {
    void router.loadRouteChunk(router.routesById[routeId]);
  }
};

const runWhenIdle = (callback: () => void): void => {
  if (typeof window.requestIdleCallback === "function") {
    window.requestIdleCallback(callback);
  } else {
    setTimeout(callback, 1000);
  }
};

// In development the unbundled modules would compete with the page's own requests.
if (import.meta.env.PROD) {
  const unsubscribeFirstRender = router.subscribe("onRendered", () => {
    unsubscribeFirstRender();
    runWhenIdle(preloadTableRoutes);
  });
}

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      refetchOnWindowFocus: false,
    },
  },
});

declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}

const enableMocking = async (): Promise<void> => {
  if (!env.isMock) return;
  const { worker } = await import("./mocks/browser");
  await worker.start({
    onUnhandledRequest: "bypass",
    serviceWorker: { url: `${env.basePath}/mockServiceWorker.js` },
  });
};

void enableMocking().then(() => {
  const rootElement = document.getElementById("root");
  if (rootElement === null) {
    throw new Error("Root element #root not found");
  }
  ReactDOM.createRoot(rootElement).render(
    <StrictMode>
      <QueryClientProvider client={queryClient}>
        <RouterProvider router={router} />
      </QueryClientProvider>
    </StrictMode>,
  );
});
