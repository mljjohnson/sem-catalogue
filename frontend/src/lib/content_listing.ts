import type { ListingSummary } from "../types_content";

/** Infer section for rows saved before listing_section existed. */
export function listingSectionOf(l: Pick<ListingSummary, "listing_section" | "card_type">): "main" | "carousel" {
  if (l.listing_section === "carousel") return "carousel";
  if (l.listing_section === "main") return "main";
  return l.card_type === "carousel_card" ? "carousel" : "main";
}

export function isCarouselSection(l: Pick<ListingSummary, "listing_section" | "card_type">): boolean {
  return listingSectionOf(l) === "carousel";
}

/**
 * Human-readable position: main list P1..Pn; carousel R{rail}·{slot} (per-rail numbering).
 * FPO in carousel: FPO R{rail}·{slot}.
 */
export function formatListingPositionText(l: ListingSummary): string {
  const sec = listingSectionOf(l);
  const rail = l.carousel_rail_index;
  const pos = l.position;
  const isFpo = l.card_type === "fpo" || l.card_type === "credit_card_fpo";

  if (sec === "main") {
    if (isFpo) return "FPO";
    return pos != null ? `P${pos}` : "—";
  }

  const r = rail != null && rail >= 1 ? rail : 1;
  const p = pos != null ? pos : "—";
  if (isFpo) return `FPO R${r}·${p}`;
  return `R${r}·${p}`;
}
