import axios from "axios";
import type {
  ContentFacetsResponse,
  ContentFilters,
  ContentPagesResponse,
  NofollowIssuesResponse,
} from "../types_content";

function deriveContentApiBase(): string {
  // 1) Explicit content API URL wins
  const explicitContentBase = process.env.NEXT_PUBLIC_CONTENT_API_URL;
  if (explicitContentBase) return explicitContentBase;

  // 2) Follow SEM app base when available
  const semBase = process.env.NEXT_PUBLIC_API_URL;
  if (semBase) {
    if (semBase.includes("/sem-api")) {
      // TEMP COMPAT: route content through /sem-api until edge/proxy exposes /content-v1-api.
      // Expected path becomes /sem-api/content-v1-api/*.
      // TODO: Switch back to /content-v1-api once staging/prod routing is updated.
      return semBase.replace(/\/sem-api\/?$/, "/sem-api/content-v1-api");
    }
    return `${semBase.replace(/\/$/, "")}/content-v1-api`;
  }

  // 3) Local default
  return "http://localhost:8083/content-v1-api";
}

export const CONTENT_API_BASE = deriveContentApiBase();

function buildQuery(params: Record<string, unknown>): string {
  const usp = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v === undefined || v === null || v === "") return;
    if (Array.isArray(v)) {
      if (!v.length) return;
      usp.append(k, v.join(","));
      return;
    }
    usp.append(k, String(v));
  });
  return usp.toString();
}

export async function fetchContentPages(filters: ContentFilters): Promise<ContentPagesResponse> {
  const query = buildQuery({
    region: filters.region ?? "us",
    search: filters.search,
    brand_name: filters.brand_name,
    product_id: filters.product_id,
    vertical: filters.vertical,
    primary_category: filters.primary_category,
    component_filters: filters.component_filters,
    is_llm_template: filters.is_llm_template ?? undefined,
    has_promotions: filters.has_promotions ?? undefined,
    has_lto: filters.has_lto ?? undefined,
    is_monetised: filters.is_monetised ?? undefined,
    catalogued: filters.catalogued ?? undefined,
    limit: filters.limit ?? 50,
    offset: filters.offset ?? 0,
  });
  const { data } = await axios.get<ContentPagesResponse>(`${CONTENT_API_BASE}/pages?${query}`);
  return data;
}

export async function fetchContentFacets(): Promise<ContentFacetsResponse> {
  const { data } = await axios.get<ContentFacetsResponse>(`${CONTENT_API_BASE}/facets`);
  return data;
}

export async function fetchNofollowIssuePages(
  limit = 200,
  offset = 0,
): Promise<NofollowIssuesResponse> {
  const query = buildQuery({ limit, offset });
  const { data } = await axios.get<NofollowIssuesResponse>(`${CONTENT_API_BASE}/utils/nofollow-issues?${query}`);
  return data;
}

export function buildContentExportCsvUrl(filters: ContentFilters): string {
  const query = buildQuery({
    region: filters.region ?? "us",
    search: filters.search,
    brand_name: filters.brand_name,
    product_id: filters.product_id,
    vertical: filters.vertical,
    primary_category: filters.primary_category,
    component_filters: filters.component_filters,
    is_llm_template: filters.is_llm_template ?? undefined,
    has_promotions: filters.has_promotions ?? undefined,
    has_lto: filters.has_lto ?? undefined,
    is_monetised: filters.is_monetised ?? undefined,
    catalogued: filters.catalogued ?? undefined,
  });
  return `${CONTENT_API_BASE}/pages/export.csv?${query}`;
}

/** Full nofollow-issues list (latest extract, up to 50k rows) — not limited to the current table page. */
export function buildNofollowIssuesExportCsvUrl(): string {
  return `${CONTENT_API_BASE}/utils/nofollow-issues/export.csv`;
}
