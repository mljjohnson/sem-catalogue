import axios from "axios";
import qs from "qs";
import type { Filters, PagesResponse } from "../types";

const LOCAL_DEFAULT = "http://localhost:8000/sem-api";

function isLocalDevHost(hostname: string): boolean {
  return hostname === "localhost" || hostname === "127.0.0.1";
}

/**
 * SEM API base URL.
 * - Browser on deployed hosts: same origin + /sem-api (www and non-www both work).
 * - Local dev + SSR: NEXT_PUBLIC_API_URL or localhost:8000/sem-api.
 */
export function getApiBase(): string {
  if (typeof window !== "undefined" && !isLocalDevHost(window.location.hostname)) {
    return `${window.location.origin}/sem-api`;
  }
  return process.env.NEXT_PUBLIC_API_URL || LOCAL_DEFAULT;
}

export function getVisionBase(): string {
  return `${getApiBase()}/content-vision-api`;
}

export function getWebsearchBase(): string {
  return `${getApiBase()}/content-websearch-api`;
}

export async function fetchPages(filters: Filters): Promise<PagesResponse> {
  const query = qs.stringify(
    {
      search: filters.search || undefined,
      coupons: filters.coupons ?? undefined,
      promotions: filters.promotions ?? undefined,
      brands: filters.brands && filters.brands.length ? filters.brands : undefined,
      primary_category: filters.primary_category || undefined,
      vertical: filters.vertical || undefined,
      template_type: filters.template_type || undefined,
      status: filters.status,
      publisher: filters.publisher || undefined,
      limit: filters.limit ?? 50,
      offset: filters.offset ?? 0,
      sort: filters.sort || "last_seen:desc",
    },
    { arrayFormat: "repeat" }
  );

  const { data } = await axios.get<PagesResponse>(`${getApiBase()}/pages?${query}`);
  return data;
}

export function buildExportCsvUrl(filters: Filters): string {
  const query = qs.stringify(
    {
      search: filters.search || undefined,
      coupons: filters.coupons ?? undefined,
      promotions: filters.promotions ?? undefined,
      brands: filters.brands && filters.brands.length ? filters.brands : undefined,
      primary_category: filters.primary_category || undefined,
      vertical: filters.vertical || undefined,
      template_type: filters.template_type || undefined,
      status: filters.status,
      publisher: filters.publisher || undefined,
      sort: filters.sort || "last_seen:desc",
    },
    { arrayFormat: "repeat" }
  );
  return `${getApiBase()}/pages/export.csv?${query}`;
}
