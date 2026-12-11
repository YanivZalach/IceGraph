import { useEffect } from "react";
import { sendPageClosed, sendPageHeartbeat } from "./api/desktopQueries";

const HEARTBEAT_INTERVAL_MS = 15000;
const PAGE_ID_BYTES = 16;

// crypto.randomUUID is unavailable on plain HTTP deployments, which also load this module.
const createPageId = (): string =>
  Array.from(crypto.getRandomValues(new Uint8Array(PAGE_ID_BYTES)), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");

let pageId: string | undefined;

const getPageId = (): string => {
  pageId ??= createPageId();
  return pageId;
};

const reportHeartbeat = (): void => {
  sendPageHeartbeat(getPageId()).catch((error: unknown) => {
    console.warn("Failed to report this page to the desktop app", error);
  });
};

// The desktop app stops once no page is open, so each page reports itself while open and says when it closes.
export const useDesktopPageSession = (isDesktop: boolean): void => {
  useEffect(() => {
    if (!isDesktop) return;
    const handlePageHide = (): void => {
      void sendPageClosed(getPageId()).catch(() => undefined);
    };
    reportHeartbeat();
    const intervalId = window.setInterval(
      reportHeartbeat,
      HEARTBEAT_INTERVAL_MS,
    );
    window.addEventListener("pagehide", handlePageHide);
    window.addEventListener("pageshow", reportHeartbeat);
    return () => {
      window.clearInterval(intervalId);
      window.removeEventListener("pagehide", handlePageHide);
      window.removeEventListener("pageshow", reportHeartbeat);
    };
  }, [isDesktop]);
};
