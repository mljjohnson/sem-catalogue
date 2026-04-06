import axios from "axios";
import type { ContentFilters, ContentPagesResponse } from "../types_content";

export const CONTENT_API_BASE =
  process.env.NEXT_PUBLIC_CONTENT_API_URL || "http://localhost:8000/content-api";

function buildQuery(params: Record<string, unknown>): string {
  const usp = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v === undefined || v === null || v === "") return;
    usp.append(k, String(v));
  });
  return usp.toString();
}

export async function fetchContentPages(filters: ContentFilters): Promise<ContentPagesResponse> {
  const query = buildQuery({
    search: filters.search,
    brand_name: filters.brand_name,
    vertical: filters.vertical,
    primary_category: filters.primary_category,
    card_type: filters.card_type,
    has_promotions: filters.has_promotions ?? undefined,
    is_monetised: filters.is_monetised ?? undefined,
    catalogued: filters.catalogued ?? undefined,
    limit: filters.limit ?? 50,
    offset: filters.offset ?? 0,
  });
  const { data } = await axios.get<ContentPagesResponse>(`${CONTENT_API_BASE}/pages?${query}`);
  return data;
}

export function buildContentExportCsvUrl(filters: ContentFilters): string {
  const query = buildQuery({
    search: filters.search,
    brand_name: filters.brand_name,
    vertical: filters.vertical,
    primary_category: filters.primary_category,
    card_type: filters.card_type,
    has_promotions: filters.has_promotions ?? undefined,
    is_monetised: filters.is_monetised ?? undefined,
    catalogued: filters.catalogued ?? undefined,
  });
  return `${CONTENT_API_BASE}/pages/export.csv?${query}`;
}
