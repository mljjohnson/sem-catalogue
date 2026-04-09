export type ListingSummary = {
  id: number;
  card_type: "fpo" | "product_card" | "llm_template_card" | "credit_card_fpo" | "carousel_card";
  position: number | null;
  is_monetised: boolean;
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
  button_link_url: string | null;
  button_link_type: "internal" | "external" | "none" | null;
  button_link_nofollow: boolean | null;
  name_link_url: string | null;
  name_link_type: "internal" | "external" | "none" | null;
  name_link_nofollow: boolean | null;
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
  button_link_url: string | null;
  button_link_type: "internal" | "external" | "none" | null;
  button_link_nofollow: boolean | null;
  name_link_url: string | null;
  name_link_type: "internal" | "external" | "none" | null;
  name_link_nofollow: boolean | null;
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
  sessions: number | null;
  catalogued: number;
  fpo_count: number;
  product_card_count: number;
  has_promotions: boolean;
  airtable_id: string | null;
  channel: string | null;
  team: string | null;
  brand: string | null;
  page_status: string | null;
  listings: ListingSummary[];
};

export type ContentPagesResponse = {
  total: number;
  limit: number;
  offset: number;
  pages: ContentPage[];
};

export type ContentFilters = {
  search?: string;
  brand_name?: string;
  vertical?: string;
  primary_category?: string;
  card_type?: string;
  has_promotions?: boolean | null;
  is_monetised?: boolean | null;
  catalogued?: number | null;
  limit?: number;
  offset?: number;
};
