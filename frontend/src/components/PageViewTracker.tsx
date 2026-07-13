"use client";

import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";
import { trackPageView } from "@/src/lib/adoption";

/**
 * Records an adoption event whenever the user navigates to a new in-app route.
 * Pathname is relative to Next.js basePath (/catalogue) — e.g. /sem, /content.
 */
export default function PageViewTracker() {
  const pathname = usePathname();
  const lastTracked = useRef<string | null>(null);

  useEffect(() => {
    if (!pathname || pathname === lastTracked.current) return;
    lastTracked.current = pathname;
    void trackPageView(pathname);
  }, [pathname]);

  return null;
}
