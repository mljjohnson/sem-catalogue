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

export async function fetchAdoptionData(params: {
  granularity: Granularity;
  dateRange: DateRange;
  userName?: string | null;
  excludeDevUsers?: boolean;
}): Promise<AdoptionResponse> {
  const searchParams = new URLSearchParams();
  searchParams.set("granularity", params.granularity);
  searchParams.set("date_range", params.dateRange);
  if (params.userName && params.userName.trim()) {
    searchParams.set("user_name", params.userName.trim());
  }
  if (params.excludeDevUsers) {
    searchParams.set("exclude_dev_users", "true");
  }

  const url = `${getApiBase()}/adoption/data?${searchParams.toString()}`;
  const { data } = await axios.get<AdoptionResponse>(url);
  return data;
}

