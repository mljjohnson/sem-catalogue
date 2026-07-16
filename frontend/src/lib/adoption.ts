import axios from "axios";
import { getApiBase } from "./api";

export type Granularity = "daily" | "weekly" | "monthly";

export type DateRange = "7d" | "month" | "3m" | "6m" | "year" | "all";

export interface AdoptionTimePoint {
  period: string;
  pagesViewed: number;
  uniqueUsers: number;
  hoursSaved: number;
}

export interface AdoptionSummary {
  totalPageViews: number;
  uniqueUsers: number;
  hoursSaved: number;
  avgPageViewsPerPeriod: number;
}

export interface AdoptionResponse {
  timeSeries: AdoptionTimePoint[];
  summary: AdoptionSummary;
  uniqueUsersList: string[];
}

export type CatalogueSurface = "all" | "sem" | "content";

export interface AdoptionEvent {
  id: number;
  viewedAt: string | null;
  userName: string | null;
  userEmail: string | null;
  routePath: string | null;
  pageId: string;
  pageLabel: string;
  surface?: "sem" | "content" | "other";
}

export interface AdoptionEventsResponse {
  items: AdoptionEvent[];
  total: number;
  limit: number;
  offset: number;
}

export interface AdoptionPageBreakdown {
  routePath: string | null;
  pageId: string;
  pageLabel: string;
  views: number;
  uniqueUsers: number;
}

export interface AdoptionPageBreakdownResponse {
  items: AdoptionPageBreakdown[];
}

type AdoptionFilterParams = {
  dateRange: DateRange;
  userName?: string | null;
  excludeDevUsers?: boolean;
  routePrefix?: string | null;
};

function buildFilterParams(params: AdoptionFilterParams): URLSearchParams {
  const searchParams = new URLSearchParams();
  searchParams.set("date_range", params.dateRange);
  if (params.userName?.trim()) {
    searchParams.set("user_name", params.userName.trim());
  }
  if (params.excludeDevUsers) {
    searchParams.set("exclude_dev_users", "true");
  }
  if (params.routePrefix?.trim()) {
    searchParams.set("route_prefix", params.routePrefix.trim());
  }
  return searchParams;
}

export async function fetchAdoptionData(params: {
  granularity: Granularity;
  dateRange: DateRange;
  userName?: string | null;
  excludeDevUsers?: boolean;
  routePrefix?: string | null;
}): Promise<AdoptionResponse> {
  const searchParams = buildFilterParams(params);
  searchParams.set("granularity", params.granularity);

  const url = `${getApiBase()}/adoption/data?${searchParams.toString()}`;
  const { data } = await axios.get<AdoptionResponse>(url);
  return data;
}

export async function fetchAdoptionEvents(params: AdoptionFilterParams & {
  limit?: number;
  offset?: number;
}): Promise<AdoptionEventsResponse> {
  const searchParams = buildFilterParams(params);
  if (params.limit != null) searchParams.set("limit", String(params.limit));
  if (params.offset != null) searchParams.set("offset", String(params.offset));

  const url = `${getApiBase()}/adoption/events?${searchParams.toString()}`;
  const { data } = await axios.get<AdoptionEventsResponse>(url);
  return data;
}

export async function fetchAdoptionPageBreakdown(
  params: AdoptionFilterParams & { limit?: number },
): Promise<AdoptionPageBreakdownResponse> {
  const searchParams = buildFilterParams(params);
  if (params.limit != null) searchParams.set("limit", String(params.limit));

  const url = `${getApiBase()}/adoption/page-breakdown?${searchParams.toString()}`;
  const { data } = await axios.get<AdoptionPageBreakdownResponse>(url);
  return data;
}

/** Fire-and-forget app route view tracking (non-critical). */
export async function trackPageView(routePath: string): Promise<void> {
  const path = routePath.trim();
  if (!path) return;

  const headers: Record<string, string> = { "Content-Type": "application/json" };
  const token = typeof window !== "undefined" ? localStorage.getItem("auth_token") || "" : "";
  if (token) headers.Authorization = token;

  try {
    await fetch(`${getApiBase()}/track/page-view`, {
      method: "POST",
      headers,
      credentials: "include",
      body: JSON.stringify({ route_path: path }),
    });
  } catch {
    // Tracking is best-effort
  }
}
