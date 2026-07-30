/** From extract JSON — offers not duplicated on any FPO/product/carousel card */
export type StandalonePromotion = {
  description?: string;
  code?: string;
  affiliate_link?: string;
  item_id?: string;
};

export type ListingSummary = {
  id: number;
  /** fpo | product_card | credit_card_fpo | cta_builder; older DB rows may use other values. */
  card_type:
    | "fpo"
    | "product_card"
    | "credit_card_fpo"
    | "carousel_card"
    | "table_widget"
    | "cta_builder";
  /** main for new pipeline; legacy may be carousel. */
  listing_section?: "main" | "carousel" | null;
  /** 1-based rail index when listing_section is carousel. */
  carousel_rail_index?: number | null;
  position: number | null;
  is_monetised: boolean;
  network: string | null;
  brand_name: string | null;
  product_name: string | null;
  superlative: string | null;
  star_rating: string | null;
  item_id: string | null;
  has_cta: boolean;
  cta_text: string | null;
  image_link_url: string | null;
  image_link_type: "internal" | "external" | "none" | null;
  image_link_nofollow: boolean | null;
  image_link_follow: boolean | null;
  button_link_url: string | null;
  button_link_type: "internal" | "external" | "none" | null;
  button_link_nofollow: boolean | null;
  button_link_follow: boolean | null;
  name_link_url: string | null;
  name_link_type: "internal" | "external" | "none" | null;
  name_link_nofollow: boolean | null;
  name_link_follow: boolean | null;
  has_promotion: boolean;
  is_lto: boolean;
  promotion_text: string | null;
};

export type ListingDetail = ListingSummary & {
  extract_id: number;
  item_id: string | null;
  image_link_url: string | null;
  image_link_type: "internal" | "external" | "none" | null;
  image_link_nofollow: boolean | null;
  image_link_follow: boolean | null;
  button_link_url: string | null;
  button_link_type: "internal" | "external" | "none" | null;
  button_link_nofollow: boolean | null;
  button_link_follow: boolean | null;
  name_link_url: string | null;
  name_link_type: "internal" | "external" | "none" | null;
  name_link_nofollow: boolean | null;
  name_link_follow: boolean | null;
  created_at: string | null;
};

export type ContentPage = {
  page_id: string;
  url: string;
  canonical_url: string;
  status_code: number;
  vertical: string | null;
  primary_category: string | null;
  first_seen: string | null;
  last_seen: string | null;
  /** Editorial on-page stamp (Audited & Verified), ISO string; not article modified time */
  audited_verified_at: string | null;
  sessions: number | null;
  catalogued: number;
  fpo_count: number;
  product_card_count: number;
  carousel_card_count: number;
  has_promotions: boolean;
  airtable_id: string | null;
  channel: string | null;
  team: string | null;
  brand: string | null;
  page_status: string | null;
  is_llm_template: boolean;
  listings: ListingSummary[];
};

export type ContentPagesResponse = {
  total: number;
  limit: number;
  offset: number;
  pages: ContentPage[];
};

export type ContentFacetsResponse = {
  brands: string[];
  primary_categories: string[];
  verticals: string[];
};

/** Pages with ≥1 beta card matching NofollowBadge rules (latest deterministic run). */
export type NofollowIssuePageRow = {
  page_id: string;
  url: string;
  vertical: string | null;
  primary_category: string | null;
  last_seen: string | null;
  /** ISO timestamp of the latest deterministic beta run. */
  run_at?: string | null;
  run_id?: number | null;
  affected_listing_count: number;
  affected_card_count?: number;
  source?: string;
};

export type NofollowIssuesResponse = {
  total: number;
  limit: number;
  offset: number;
  source?: string;
  pages: NofollowIssuePageRow[];
};

export type ContentFilters = {
  /** Country/region scope for URL-path-based filtering: us | uk | ca | au | all */
  region?: "us" | "uk" | "ca" | "au" | "all";
  search?: string;
  brand_name?: string;
  /** Substring match on listing item_id (Product ID) from the latest extract */
  product_id?: string;
  vertical?: string;
  /** Single or multi category filter (sent as comma-separated query). */
  primary_category?: string | string[];
  /** Multi-select page component filter options (has/no component conditions). */
  component_filters?: string[];
  /** Page template: Best Listing V2 vs standard (not the same as card_type). */
  is_llm_template?: boolean | null;
  has_promotions?: boolean | null;
  /** Latest extract: at least one listing with is_lto (Limited Time Offer) */
  has_lto?: boolean | null;
  is_monetised?: boolean | null;
  catalogued?: number | null;
  limit?: number;
  offset?: number;
};
