import axios from "axios";
import type {
  ContentFacetsResponse,
  ContentFilters,
  ContentPagesResponse,
  NofollowIssuesResponse,
} from "../types_content";
import { getApiBase } from "./api";

export function getContentApiBase(): string {
  // 1) Explicit content API URL wins
  const explicitContentBase = process.env.NEXT_PUBLIC_CONTENT_API_URL;
  if (explicitContentBase) return explicitContentBase;

  // 2) Follow SEM app base (same-origin /sem-api on deployed hosts)
  const semBase = getApiBase();
  if (semBase.includes("/sem-api")) {
    // TEMP COMPAT: route content through /sem-api until edge/proxy exposes /content-v1-api.
    return semBase.replace(/\/sem-api\/?$/, "/sem-api/content-v1-api");
  }
  return `${semBase.replace(/\/$/, "")}/content-v1-api`;
}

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
  const { data } = await axios.get<ContentPagesResponse>(`${getContentApiBase()}/pages?${query}`);
  return data;
}

export async function fetchContentFacets(): Promise<ContentFacetsResponse> {
  const { data } = await axios.get<ContentFacetsResponse>(`${getContentApiBase()}/facets`);
  return data;
}

export async function fetchNofollowIssuePages(
  limit = 200,
  offset = 0,
): Promise<NofollowIssuesResponse> {
  const query = buildQuery({ limit, offset });
  // Beta / deterministic catalogue — same store daily tasks write to.
  const { data } = await axios.get<NofollowIssuesResponse>(
    `${getApiBase()}/content-api/utils/nofollow-issues?${query}`,
  );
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
  return `${getContentApiBase()}/pages/export.csv?${query}`;
}

/** Full nofollow-issues list from latest deterministic beta runs. */
export function buildNofollowIssuesExportCsvUrl(): string {
  return `${getApiBase()}/content-api/utils/nofollow-issues/export.csv`;
}
