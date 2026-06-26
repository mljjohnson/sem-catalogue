"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import {
  Card, Typography, Input, Button, Space, Switch, Table, Tag, Tooltip, message, Statistic, Row, Col, Drawer, Divider, Modal, Select,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  PlayCircleFilled, CheckCircleFilled, CloseCircleFilled, BulbOutlined,
  LinkOutlined, ExperimentOutlined, InfoCircleOutlined, CopyOutlined,
  UnorderedListOutlined, SearchOutlined,
} from "@ant-design/icons";
import { NavBar } from "../page";

const { Text, Title } = Typography;

const API_BASE = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000/sem-api";

const MAX_URLS = 50;
const CONCURRENCY = 10;
const POLL_INTERVAL_MS = 4000;

// Models available in the dropdowns. Order = display order.
// We don't validate against this list server-side — the backend just passes
// the string to OpenAI, which is the source of truth on what works.
const MODEL_OPTIONS = [
  { value: "gpt-5.5", label: "gpt-5.5" },
  { value: "gpt-5.4", label: "gpt-5.4" },
  { value: "gpt-5.4-mini", label: "gpt-5.4-mini" },
  { value: "gpt-4o", label: "gpt-4o" },
  { value: "gpt-4", label: "gpt-4" },
];
const DEFAULT_CATALOGUE_MODEL = "gpt-4o";
const DEFAULT_VALIDATION_MODEL = "gpt-4o";

// ─── types ───────────────────────────────────────────────────────────────────

type LoadStatus =
  | "pending"
  | "looking_up"
  | "extracting"
  | "loaded"
  | "no_products"
  | "load_failed"
  | "redirected"
  | "unreachable"
  | "validating"
  | "validated"
  | "validate_failed";

type Verdict = "pass" | "issues_found" | "fail" | null;

type ValidationIssue = {
  type?: string;
  description?: string;
  approximate_location?: string;
  card_index?: number;
  field?: string;
  expected?: string;
  got?: string;
  evidence?: string;
  issue?: string;
};

type FullValidation = {
  status?: string;
  verdict?: Verdict;
  summary?: string;
  missing_widgets?: ValidationIssue[];
  extra_cards?: ValidationIssue[];
  field_issues?: ValidationIssue[];
  confidence?: number;
  duration_ms?: number;
  model?: string;
  error?: string;
} | null;

type PickerItem = {
  page_id: string;
  url: string;
  vertical: string | null;
  primary_category: string | null;
  page_type: string | null;
  status: "catalogued" | "failed" | "untried";
  latest_run_id: number | null;
  latest_run_at: string | null;
};

type Row = {
  url: string;
  run_id: number | null;
  status: LoadStatus;
  reused: boolean;          // true if the run already existed and we didn't re-extract
  cards_returned: number;
  error?: string;
  // Redirect info
  redirect_status?: number;
  redirect_location?: string;
  // Unreachable info
  http_status?: number;
  // Validation summary
  verdict?: Verdict;
  missing?: number;
  extra?: number;
  field_issues?: number;
  validation_error?: string;
  // Full validation object for drawer
  validation_full?: FullValidation;
};

// ─── helpers ─────────────────────────────────────────────────────────────────

async function fetchJSON(url: string, init?: RequestInit) {
  const r = await fetch(url, init);
  if (!r.ok) {
    const detail = await r.json().catch(() => ({}));
    throw new Error(detail.detail || `HTTP ${r.status}`);
  }
  return r.json();
}

async function lookupExistingRun(url: string): Promise<any | null> {
  try {
    return await fetchJSON(`${API_BASE}/content-api/runs/by-url?url=${encodeURIComponent(url)}`);
  } catch {
    return null;
  }
}

async function pollRunUntilDone(runId: number, pickStatus: (r: any) => string | undefined, timeoutMs = 5 * 60 * 1000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    await new Promise((res) => setTimeout(res, POLL_INTERVAL_MS));
    try {
      const updated = await fetchJSON(`${API_BASE}/content-api/runs/${runId}`);
      const status = pickStatus(updated);
      if (status && status !== "pending" && status !== "running" && status !== "queued") {
        return updated;
      }
    } catch {
      // transient — keep polling
    }
  }
  throw new Error("timed out waiting for completion");
}

// Limited-concurrency map over an array of tasks (returns when ALL are done)
async function runWithConcurrency<T, R>(items: T[], limit: number, worker: (item: T, index: number) => Promise<R>): Promise<R[]> {
  const results: R[] = new Array(items.length);
  let next = 0;
  const runners: Promise<void>[] = [];
  for (let c = 0; c < Math.min(limit, items.length); c++) {
    runners.push((async () => {
      while (true) {
        const i = next++;
        if (i >= items.length) return;
        try {
          results[i] = await worker(items[i], i);
        } catch (e) {
          results[i] = e as R;
        }
      }
    })());
  }
  await Promise.all(runners);
  return results;
}

function summariseValidation(row: Row): { verdict: Verdict; missing: number; extra: number; field_issues: number } | null {
  if (row.verdict === undefined && row.verdict === null) return null;
  return {
    verdict: row.verdict ?? null,
    missing: row.missing ?? 0,
    extra: row.extra ?? 0,
    field_issues: row.field_issues ?? 0,
  };
}

// ─── aggregated issue summary ───────────────────────────────────────────────
//
// After a batch validation finishes, we collect every flagged issue across the
// run set into a single markdown block. The user copies this and pastes it
// back to Claude so we can fix the underlying extraction bugs without
// re-clicking through each row's drawer.
//
// Only rows where verdict != "pass" are included — pass rows are noise. We do
// include validate_failed rows because a recurring screenshot/vision error is
// itself a signal worth surfacing.

function hasAnyIssue(r: Row): boolean {
  if (r.status === "validate_failed") return true;
  if (!r.validation_full) return false;
  const v = r.validation_full;
  if (v.verdict === "fail" || v.verdict === "issues_found") return true;
  return false;
}

function buildAggregatedSummary(rows: Row[]): string {
  const validatedRows = rows.filter((r) => r.validation_full || r.status === "validate_failed");
  if (validatedRows.length === 0) return "";

  const passCount = validatedRows.filter((r) => r.validation_full?.verdict === "pass").length;
  const issuesCount = validatedRows.filter((r) => r.validation_full?.verdict === "issues_found").length;
  const failCount = validatedRows.filter((r) => r.validation_full?.verdict === "fail").length;
  const validateFailedCount = validatedRows.filter((r) => r.status === "validate_failed").length;

  const lines: string[] = [];
  lines.push(`# Validation summary`);
  lines.push("");
  lines.push(
    `${validatedRows.length} URL${validatedRows.length === 1 ? "" : "s"} validated · ` +
    `${passCount} pass · ${issuesCount} issues_found · ${failCount} fail · ${validateFailedCount} validation error${validateFailedCount === 1 ? "" : "s"}`
  );
  lines.push("");

  const problemRows = validatedRows.filter(hasAnyIssue);
  if (problemRows.length === 0) {
    lines.push("All validated URLs passed — no issues to investigate.");
    return lines.join("\n");
  }

  lines.push(`## Issues to investigate (${problemRows.length})`);
  lines.push("");

  for (const r of problemRows) {
    const v = r.validation_full;
    const headerBits: string[] = [];
    if (r.run_id) headerBits.push(`run #${r.run_id}`);
    if (v?.verdict) headerBits.push(`verdict: ${v.verdict}`);
    else if (r.status === "validate_failed") headerBits.push(`verdict: validation_error`);
    if (typeof v?.confidence === "number") headerBits.push(`confidence ${Math.round(v.confidence * 100)}%`);

    lines.push(`### ${r.url}`);
    if (headerBits.length) lines.push(`_${headerBits.join(" · ")}_`);

    if (v?.summary) {
      lines.push("");
      lines.push(`Summary: ${v.summary}`);
    }
    if (r.validation_error) {
      lines.push("");
      lines.push(`Validation error: ${r.validation_error}`);
    }

    if ((v?.missing_widgets?.length ?? 0) > 0) {
      lines.push("");
      lines.push(`Missing widgets (${v!.missing_widgets!.length}):`);
      for (const m of v!.missing_widgets!) {
        const loc = m.approximate_location ? ` (${m.approximate_location})` : "";
        lines.push(`- ${m.type ?? "?"} · ${m.description ?? ""}${loc}`);
      }
    }

    if ((v?.extra_cards?.length ?? 0) > 0) {
      lines.push("");
      lines.push(`Extra cards (${v!.extra_cards!.length}):`);
      for (const e of v!.extra_cards!) {
        lines.push(`- card #${e.card_index} · ${e.issue ?? ""}`);
      }
    }

    if ((v?.field_issues?.length ?? 0) > 0) {
      lines.push("");
      lines.push(`Field issues (${v!.field_issues!.length}):`);
      for (const f of v!.field_issues!) {
        const evidence = f.evidence ? ` — evidence: ${f.evidence}` : "";
        lines.push(`- card #${f.card_index} · ${f.field ?? "?"} — got "${f.got ?? ""}", expected "${f.expected ?? ""}"${evidence}`);
      }
    }

    lines.push("");
  }

  return lines.join("\n").trimEnd();
}

// ─── component ───────────────────────────────────────────────────────────────

const STORAGE_KEY = "content:batch-state:v1";

type PersistedState = {
  urlText: string;
  recatalogue: boolean;
  rows: Row[];
  catalogueModel?: string;
  validationModel?: string;
  selectedVertical?: string;
  selectedPageType?: string;
  loadCount?: number;
  loadBucket?: "uncatalogued" | "catalogued" | "all";
};

type PathCombination = {
  vertical: string;
  page_type: string;
  page_count: number;
};

type PathStatus =
  | "untested"
  | "in_progress"
  | "done"
  | "needs_work";

type PathStatusRow = {
  page_type: string;
  vertical: string;
  status: PathStatus;
  notes: string | null;
  last_tested_at: string | null;
  last_tested_by: string | null;
  updated_at: string | null;
};

const PATH_STATUS_OPTIONS: { value: PathStatus; label: string; color: string }[] = [
  { value: "untested", label: "Untested", color: "default" },
  { value: "in_progress", label: "In progress", color: "blue" },
  { value: "done", label: "Done", color: "green" },
  { value: "needs_work", label: "Needs work", color: "red" },
];

function loadPersisted(): PersistedState | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return null;
    return JSON.parse(raw) as PersistedState;
  } catch {
    return null;
  }
}

function savePersisted(state: PersistedState) {
  if (typeof window === "undefined") return;
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
  } catch {
    // ignore quota / serialisation errors
  }
}

export default function BatchValidatePage() {
  // IMPORTANT: don't read localStorage during state init — it causes a
  // hydration mismatch (server renders "", client renders persisted value).
  // We hydrate from localStorage in a useEffect after mount instead.
  const [urlText, setUrlText] = React.useState<string>("");
  const [recatalogue, setRecatalogue] = React.useState<boolean>(false);
  const [rows, setRows] = React.useState<Row[]>([]);
  const [hydrated, setHydrated] = React.useState(false);
  const [loading, setLoading] = React.useState(false);
  const [validating, setValidating] = React.useState(false);
  const [drawerRow, setDrawerRow] = React.useState<Row | null>(null);
  // Model overrides — sent with extract/validate calls. Persisted across page loads.
  const [catalogueModel, setCatalogueModel] = React.useState<string>(DEFAULT_CATALOGUE_MODEL);
  const [validationModel, setValidationModel] = React.useState<string>(DEFAULT_VALIDATION_MODEL);

  // Path-based testing workflow state.
  // The user picks a (vertical, page_type) tuple → loads N URLs of that path
  // → catalogues + validates → reviews → marks the path Done.
  const [combinations, setCombinations] = React.useState<PathCombination[]>([]);
  const [combinationsLoading, setCombinationsLoading] = React.useState(false);
  const [selectedVertical, setSelectedVertical] = React.useState<string | undefined>();
  const [selectedPageType, setSelectedPageType] = React.useState<string | undefined>();
  const [loadCount, setLoadCount] = React.useState<number>(5);
  const [loadBucket, setLoadBucket] = React.useState<"uncatalogued" | "catalogued" | "all">("all");

  // Path-status (from prompt_path_status) for the currently-selected path.
  const [pathStatus, setPathStatus] = React.useState<PathStatusRow | null>(null);
  const [pathStatusLoading, setPathStatusLoading] = React.useState(false);
  const [pathNotes, setPathNotes] = React.useState<string>("");
  const [pathStatusValue, setPathStatusValue] = React.useState<PathStatus>("untested");

  // Which (vertical, page_type) tuples have an addendum in extract_beta_prompts.
  const [extractAddendumPaths, setExtractAddendumPaths] = React.useState<Array<[string, string]>>([]);
  const [validateAddendumPaths, setValidateAddendumPaths] = React.useState<Array<[string, string]>>([]);

  // Read ?vertical=...&page_type=... from the URL on mount (deep links from
  // the paths matrix page). Only runs once — after that the dropdowns are
  // the source of truth.
  React.useEffect(() => {
    if (typeof window === "undefined") return;
    const params = new URLSearchParams(window.location.search);
    const v = params.get("vertical");
    const pt = params.get("page_type");
    if (v) setSelectedVertical(v);
    if (pt) setSelectedPageType(pt);
    // Intentionally empty deps — only on mount.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Modal for previewing the resolved prompt
  const [promptPreviewOpen, setPromptPreviewOpen] = React.useState(false);
  const [promptPreviewKind, setPromptPreviewKind] = React.useState<"extract" | "validate">("extract");
  const [promptPreviewLoading, setPromptPreviewLoading] = React.useState(false);
  const [promptPreviewText, setPromptPreviewText] = React.useState<string>("");
  const [promptPreviewMeta, setPromptPreviewMeta] = React.useState<{ matched_path: { page_type: string; vertical: string }; addendum: string | null } | null>(null);

  // URL picker modal state
  const [pickerOpen, setPickerOpen] = React.useState(false);
  const [pickerLoading, setPickerLoading] = React.useState(false);
  const [pickerSearch, setPickerSearch] = React.useState("");
  const [pickerItems, setPickerItems] = React.useState<PickerItem[]>([]);
  const [pickerSelectedKeys, setPickerSelectedKeys] = React.useState<React.Key[]>([]);
  // Debounce timer for the search
  const pickerSearchTimer = React.useRef<NodeJS.Timeout | null>(null);

  const fetchPickerItems = React.useCallback(async (q: string) => {
    setPickerLoading(true);
    try {
      const params = new URLSearchParams();
      params.set("bucket", "all");
      params.set("limit", "200");
      if (q.trim()) params.set("q", q.trim());
      const res = await fetch(`${API_BASE}/content-api/todo?${params.toString()}`);
      const data = await res.json();
      setPickerItems(data.items || []);
    } catch (e) {
      console.error("Picker fetch failed", e);
      setPickerItems([]);
    } finally {
      setPickerLoading(false);
    }
  }, []);

  // Load list when modal opens or search changes (debounced 250ms)
  React.useEffect(() => {
    if (!pickerOpen) return;
    if (pickerSearchTimer.current) clearTimeout(pickerSearchTimer.current);
    pickerSearchTimer.current = setTimeout(() => {
      fetchPickerItems(pickerSearch);
    }, 250);
    return () => {
      if (pickerSearchTimer.current) clearTimeout(pickerSearchTimer.current);
    };
  }, [pickerOpen, pickerSearch, fetchPickerItems]);

  // ─── path-testing workflow ────────────────────────────────────────────────
  // Fetch known (vertical, page_type) combinations from the server.
  const fetchCombinations = React.useCallback(async () => {
    setCombinationsLoading(true);
    try {
      const res = await fetch(`${API_BASE}/content-api/paths/known`);
      const data = await res.json();
      setCombinations(data.combinations || []);
    } catch (e) {
      console.error("Failed to load path combinations", e);
    } finally {
      setCombinationsLoading(false);
    }
  }, []);

  React.useEffect(() => {
    fetchCombinations();
  }, [fetchCombinations]);

  // Fetch the status row for the currently-selected path. The endpoint returns
  // all known statuses; we filter to the current path here. If no row exists
  // yet, we treat the path as "untested".
  const fetchPathStatus = React.useCallback(async () => {
    if (!selectedVertical || !selectedPageType) {
      setPathStatus(null);
      setPathNotes("");
      setPathStatusValue("untested");
      return;
    }
    setPathStatusLoading(true);
    try {
      const res = await fetch(`${API_BASE}/content-api/prompts/path-status`);
      const data = await res.json();
      const statuses: PathStatusRow[] = data.statuses || [];
      const match = statuses.find(
        (s) => s.vertical === selectedVertical && s.page_type === selectedPageType,
      );
      setPathStatus(match || null);
      setPathNotes(match?.notes || "");
      setPathStatusValue(match?.status || "untested");
      setExtractAddendumPaths(data.extract_addendum_paths || []);
      setValidateAddendumPaths(data.validate_addendum_paths || []);
    } catch (e) {
      console.error("Failed to load path status", e);
    } finally {
      setPathStatusLoading(false);
    }
  }, [selectedVertical, selectedPageType]);

  React.useEffect(() => {
    fetchPathStatus();
  }, [fetchPathStatus]);

  // Save the path's status + notes.
  const handlePathStatusSave = async (newStatus: PathStatus) => {
    if (!selectedVertical || !selectedPageType) return;
    try {
      const res = await fetch(`${API_BASE}/content-api/prompts/path-status`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          page_type: selectedPageType,
          vertical: selectedVertical,
          status: newStatus,
          notes: pathNotes,
        }),
      });
      const updated: PathStatusRow = await res.json();
      setPathStatus(updated);
      setPathStatusValue(updated.status);
      message.success(`Path marked as ${updated.status}`);
    } catch (e) {
      console.error(e);
      message.error("Failed to save path status");
    }
  };

  // Load N pages of the current path into the URL textarea.
  const handleLoadPathUrls = async () => {
    if (!selectedVertical || !selectedPageType) {
      message.warning("Pick a vertical and page type first");
      return;
    }
    try {
      const params = new URLSearchParams();
      params.set("vertical", selectedVertical);
      params.set("page_type", selectedPageType);
      params.set("bucket", loadBucket);
      params.set("limit", String(loadCount));
      const res = await fetch(`${API_BASE}/content-api/todo?${params.toString()}`);
      const data = await res.json();
      const urls = (data.items || [])
        .map((it: { url: string }) => it.url)
        .filter(Boolean)
        .slice(0, MAX_URLS);
      if (urls.length === 0) {
        message.info(`No URLs found for ${selectedVertical} / ${selectedPageType} (${loadBucket})`);
        return;
      }
      setUrlText(urls.join("\n"));
      message.success(`Loaded ${urls.length} URL${urls.length === 1 ? "" : "s"} into the batch`);
    } catch (e) {
      console.error(e);
      message.error("Failed to load URLs for path");
    }
  };

  // Preview the resolved prompt (BASE + addendum) for the selected path.
  const openPromptPreview = async (kind: "extract" | "validate") => {
    setPromptPreviewKind(kind);
    setPromptPreviewOpen(true);
    setPromptPreviewLoading(true);
    setPromptPreviewText("");
    setPromptPreviewMeta(null);
    try {
      const params = new URLSearchParams();
      if (selectedPageType) params.set("page_type", selectedPageType);
      if (selectedVertical) params.set("vertical", selectedVertical);
      const res = await fetch(`${API_BASE}/content-api/prompts/${kind}?${params.toString()}`);
      const data = await res.json();
      setPromptPreviewText(data.full_prompt || data.base_prompt || "");
      setPromptPreviewMeta(
        data.matched_path
          ? { matched_path: data.matched_path, addendum: data.addendum ?? null }
          : null,
      );
    } catch (e) {
      console.error(e);
      message.error("Failed to load prompt preview");
    } finally {
      setPromptPreviewLoading(false);
    }
  };

  // Filtered page-type options for the currently-selected vertical.
  const pageTypeOptions = React.useMemo(() => {
    if (!selectedVertical) return [];
    return combinations
      .filter((c) => c.vertical === selectedVertical)
      .map((c) => ({ value: c.page_type, label: `${c.page_type} (${c.page_count})` }));
  }, [combinations, selectedVertical]);

  const verticalOptions = React.useMemo(() => {
    const set = new Set(combinations.map((c) => c.vertical));
    return Array.from(set).sort().map((v) => ({ value: v, label: v }));
  }, [combinations]);

  // Whether the currently-selected path has an extract/validate addendum.
  const hasExtractAddendum = !!(
    selectedPageType && selectedVertical &&
    extractAddendumPaths.some(([pt, v]) => pt === selectedPageType && v === selectedVertical)
  );
  const hasValidateAddendum = !!(
    selectedPageType && selectedVertical &&
    validateAddendumPaths.some(([pt, v]) => pt === selectedPageType && v === selectedVertical)
  );

  const handlePickerAddSelected = () => {
    const selectedUrls = pickerItems
      .filter((it) => pickerSelectedKeys.includes(it.url))
      .map((it) => it.url);
    if (selectedUrls.length === 0) {
      setPickerOpen(false);
      return;
    }
    // Merge with existing textarea content, dedupe
    const existing = urlText
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter(Boolean);
    const merged = Array.from(new Set([...existing, ...selectedUrls]));
    if (merged.length > MAX_URLS) {
      message.warning(`Batch capped at ${MAX_URLS}. Showing first ${MAX_URLS}; remove some and pick again.`);
    }
    setUrlText(merged.slice(0, MAX_URLS).join("\n"));
    setPickerSelectedKeys([]);
    setPickerOpen(false);
  };

  // On first client render only, pull saved state out of localStorage.
  React.useEffect(() => {
    const saved = loadPersisted();
    if (saved) {
      setUrlText(saved.urlText || "");
      setRecatalogue(!!saved.recatalogue);
      setRows(saved.rows || []);
      if (saved.catalogueModel) setCatalogueModel(saved.catalogueModel);
      if (saved.validationModel) setValidationModel(saved.validationModel);
      if (saved.selectedVertical) setSelectedVertical(saved.selectedVertical);
      if (saved.selectedPageType) setSelectedPageType(saved.selectedPageType);
      if (typeof saved.loadCount === "number") setLoadCount(saved.loadCount);
      if (saved.loadBucket) setLoadBucket(saved.loadBucket);
    }
    setHydrated(true);
  }, []);

  // Persist on state change — but only after initial hydration so we don't
  // overwrite localStorage with the empty default before reading it.
  React.useEffect(() => {
    if (!hydrated) return;
    const sanitised = rows.map((r) => {
      const transient = r.status === "pending" || r.status === "looking_up" || r.status === "extracting" || r.status === "validating";
      if (transient) {
        return { ...r, status: "load_failed" as LoadStatus, error: "Interrupted before completion" };
      }
      return r;
    });
    savePersisted({
      urlText, recatalogue, rows: sanitised, catalogueModel, validationModel,
      selectedVertical, selectedPageType, loadCount, loadBucket,
    });
  }, [
    urlText, recatalogue, rows, hydrated, catalogueModel, validationModel,
    selectedVertical, selectedPageType, loadCount, loadBucket,
  ]);

  const handleClearBatch = () => {
    setUrlText("");
    setRows([]);
    if (typeof window !== "undefined") localStorage.removeItem(STORAGE_KEY);
    message.info("Batch cleared");
  };

  const setRow = React.useCallback((index: number, patch: Partial<Row>) => {
    setRows((prev) => prev.map((r, i) => (i === index ? { ...r, ...patch } : r)));
  }, []);

  // ── load (extract or reuse) ─────────────────────────────────────────────────

  const handleLoad = async () => {
    const urls = urlText
      .split(/\r?\n/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
    if (urls.length === 0) {
      message.warning("Enter at least one URL");
      return;
    }
    if (urls.length > MAX_URLS) {
      message.error(`Max ${MAX_URLS} URLs per batch (you have ${urls.length})`);
      return;
    }
    const deduped = Array.from(new Set(urls));
    setRows(deduped.map((u) => ({
      url: u, run_id: null, status: "pending", reused: false, cards_returned: 0,
    })));
    setLoading(true);

    await runWithConcurrency(deduped, CONCURRENCY, async (url, i) => {
      try {
        // 1. lookup
        setRow(i, { status: "looking_up" });
        const existing = recatalogue ? null : await lookupExistingRun(url);

        if (existing && !recatalogue) {
          setRow(i, {
            status: "loaded",
            reused: true,
            run_id: existing.id,
            cards_returned: existing.cards_returned ?? 0,
          });
          return;
        }

        // 2. extract
        setRow(i, { status: "extracting" });
        const queued = await fetchJSON(`${API_BASE}/content-api/runs/extract`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ url, model: catalogueModel }),
        });
        setRow(i, { run_id: queued.id });

        const finished = await pollRunUntilDone(queued.id, (r) => r?.debug?.status);
        const status = finished?.debug?.status;
        if (status === "complete") {
          setRow(i, {
            status: "loaded",
            cards_returned: finished.cards_returned ?? 0,
          });
        } else if (status === "no_data") {
          setRow(i, { status: "no_products", cards_returned: 0 });
        } else if (status === "redirected") {
          setRow(i, {
            status: "redirected",
            redirect_status: finished?.debug?.redirect_status,
            redirect_location: finished?.debug?.redirect_location,
          });
        } else if (status === "unreachable") {
          setRow(i, {
            status: "unreachable",
            http_status: finished?.debug?.http_status,
            error: finished?.debug?.error,
          });
        } else {
          setRow(i, { status: "load_failed", error: finished?.debug?.error || "extraction failed" });
        }
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        setRow(i, { status: "load_failed", error: msg });
      }
    });

    setLoading(false);
    const loadedCount = (rowsRef.current || []).filter((r) => r.status === "loaded").length;
    message.info(`Loaded ${loadedCount}/${deduped.length} URLs`);
  };

  // Keep latest rows in a ref so the final count read in handleLoad isn't stale.
  const rowsRef = React.useRef<Row[]>([]);
  React.useEffect(() => { rowsRef.current = rows; }, [rows]);

  // ── validate ────────────────────────────────────────────────────────────────

  const handleValidate = async () => {
    const targets = rows
      .map((r, i) => ({ r, i }))
      .filter(({ r }) => r.status === "loaded" && r.run_id !== null);
    if (targets.length === 0) {
      message.warning("Nothing to validate — load some URLs first");
      return;
    }
    setValidating(true);

    await runWithConcurrency(targets, CONCURRENCY, async ({ r, i }) => {
      try {
        setRow(i, { status: "validating" });
        await fetchJSON(`${API_BASE}/content-api/runs/${r.run_id}/validate`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ model: validationModel }),
        });
        const finished = await pollRunUntilDone(r.run_id as number, (run) => run?.validation?.status);
        const v = finished?.validation || {};
        if (v.status === "complete") {
          setRow(i, {
            status: "validated",
            verdict: v.verdict || null,
            missing: v.missing_widgets?.length || 0,
            extra: v.extra_cards?.length || 0,
            field_issues: v.field_issues?.length || 0,
            validation_full: v,
          });
        } else {
          setRow(i, {
            status: "validate_failed",
            validation_error: v.error || "validation failed",
            validation_full: v,
          });
        }
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        setRow(i, { status: "validate_failed", validation_error: msg });
      }
    });

    setValidating(false);
  };

  // ── aggregated issues summary ──────────────────────────────────────────────

  const aggregatedSummary = React.useMemo(() => buildAggregatedSummary(rows), [rows]);
  const aggregatedCounts = React.useMemo(() => {
    const validated = rows.filter((r) => r.validation_full || r.status === "validate_failed");
    const problems = validated.filter(hasAnyIssue);
    return { validated: validated.length, problems: problems.length };
  }, [rows]);

  const handleCopySummary = async () => {
    if (!aggregatedSummary) return;
    try {
      await navigator.clipboard.writeText(aggregatedSummary);
      message.success("Summary copied to clipboard");
    } catch {
      message.error("Couldn't access clipboard — select the text manually");
    }
  };

  // ── stats ───────────────────────────────────────────────────────────────────

  const stats = React.useMemo(() => {
    const loaded = rows.filter((r) => r.status === "loaded" || r.status === "validated" || r.status === "validate_failed" || r.status === "validating").length;
    const redirected = rows.filter((r) => r.status === "redirected").length;
    const unreachable = rows.filter((r) => r.status === "unreachable").length;
    const noProducts = rows.filter((r) => r.status === "no_products").length;
    const loadFailed = rows.filter((r) => r.status === "load_failed").length;
    const pass = rows.filter((r) => r.verdict === "pass").length;
    const issues = rows.filter((r) => r.verdict === "issues_found").length;
    const fail = rows.filter((r) => r.verdict === "fail" || r.status === "validate_failed").length;
    const reused = rows.filter((r) => r.reused).length;
    return { total: rows.length, loaded, redirected, unreachable, noProducts, loadFailed, pass, issues, fail, reused };
  }, [rows]);

  // ── table cols ──────────────────────────────────────────────────────────────

  const columns: ColumnsType<Row> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (u: string, r) => (
        <Space size={4} direction="vertical" style={{ width: "100%" }}>
          <a href={u} target="_blank" rel="noreferrer" style={{ fontSize: 12, color: "#1677ff" }}>
            <LinkOutlined style={{ marginRight: 4 }} />
            {u.length > 80 ? u.slice(0, 80) + "…" : u}
          </a>
          {r.run_id && (
            // The full-run view (with the ValidationPanel showing the LLM's
            // missing_widgets / extra_cards / field_issues output) lives at
            // /content/runs?run=ID — NOT /content?run=ID, which is
            // the pages-list page and silently ignores the query param.
            <Link href={`/content/runs?run=${r.run_id}`} target="_blank" style={{ fontSize: 11, color: "#6366f1" }}>
              <ExperimentOutlined /> Run #{r.run_id} ↗
            </Link>
          )}
        </Space>
      ),
    },
    {
      title: "Source",
      dataIndex: "reused",
      key: "reused",
      width: 90,
      render: (reused: boolean, r) => {
        if (r.status === "pending") return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        if (r.status === "looking_up" || r.status === "extracting") return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
        return reused
          ? <Tag color="blue" style={{ fontSize: 10 }}>Reused</Tag>
          : <Tag color="orange" style={{ fontSize: 10 }}>Fresh</Tag>;
      },
    },
    {
      title: "Load",
      key: "load",
      width: 200,
      render: (_: any, r) => {
        if (r.status === "pending") return <Text type="secondary" style={{ fontSize: 11 }}>queued</Text>;
        if (r.status === "looking_up") return <Text style={{ fontSize: 11, color: "#6366f1" }}>looking up…</Text>;
        if (r.status === "extracting") return <Text style={{ fontSize: 11, color: "#0891b2" }}>extracting…</Text>;
        if (r.status === "redirected") return (
          <Space direction="vertical" size={2} style={{ width: "100%" }}>
            <Tag color="gold" style={{ fontSize: 11, fontWeight: 600 }}>
              {r.redirect_status || "3xx"} REDIRECT — SKIPPED
            </Tag>
            {r.redirect_location && (
              <Text type="secondary" style={{ fontSize: 10, wordBreak: "break-all" }} ellipsis={{ tooltip: r.redirect_location }}>
                → {r.redirect_location.length > 60 ? r.redirect_location.slice(0, 60) + "…" : r.redirect_location}
              </Text>
            )}
          </Space>
        );
        if (r.status === "unreachable") return (
          <Tag color="volcano" style={{ fontSize: 11, fontWeight: 600 }}>
            {r.http_status || "4xx"} UNREACHABLE
          </Tag>
        );
        if (r.status === "no_products") return (
          <Tag style={{ fontSize: 10, background: "#f1f5f9", borderColor: "#cbd5e1", color: "#475569" }}>
            No products on page
          </Tag>
        );
        if (r.status === "load_failed") return (
          <Space size={4}>
            <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Failed</Tag>
            <Text type="secondary" style={{ fontSize: 10 }} ellipsis={{ tooltip: r.error }}>
              {r.error && r.error.length > 50 ? r.error.slice(0, 50) + "…" : r.error}
            </Text>
          </Space>
        );
        return <Tag color="green" style={{ fontSize: 10 }}><CheckCircleFilled /> {r.cards_returned} cards</Tag>;
      },
    },
    {
      title: "Validation",
      key: "validation",
      width: 220,
      render: (_: any, r) => {
        if (r.status === "validating") return <Text style={{ fontSize: 11, color: "#7c3aed" }}>validating…</Text>;
        if (r.status === "validate_failed") return (
          <Space size={4}>
            <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Failed</Tag>
            <Text type="secondary" style={{ fontSize: 10 }} ellipsis={{ tooltip: r.validation_error }}>
              {r.validation_error && r.validation_error.length > 50 ? r.validation_error.slice(0, 50) + "…" : r.validation_error}
            </Text>
          </Space>
        );
        if (r.verdict === "pass") return <Tag color="green" style={{ fontSize: 10 }}><CheckCircleFilled /> Pass</Tag>;
        if (r.verdict === "issues_found") {
          const total = (r.missing ?? 0) + (r.extra ?? 0) + (r.field_issues ?? 0);
          return (
            <Space size={4}>
              <Tag color="orange" style={{ fontSize: 10 }}><BulbOutlined /> {total} issues</Tag>
              <Text type="secondary" style={{ fontSize: 10 }}>
                {r.missing ? `${r.missing} missing` : ""}
                {r.missing && r.extra ? " · " : ""}
                {r.extra ? `${r.extra} extra` : ""}
                {(r.missing || r.extra) && r.field_issues ? " · " : ""}
                {r.field_issues ? `${r.field_issues} field` : ""}
              </Text>
            </Space>
          );
        }
        if (r.verdict === "fail") return <Tag color="red" style={{ fontSize: 10 }}><CloseCircleFilled /> Fail</Tag>;
        return <Text type="secondary" style={{ fontSize: 11 }}>—</Text>;
      },
    },
    {
      title: "",
      key: "details",
      width: 60,
      render: (_: any, r) => {
        if (r.status === "pending" || r.status === "looking_up" || r.status === "extracting" || r.status === "validating") return null;
        return (
          <Button
            size="small"
            type="link"
            icon={<InfoCircleOutlined />}
            onClick={(e) => { e.stopPropagation(); setDrawerRow(r); }}
          >
            Details
          </Button>
        );
      },
    },
  ];

  // ─────────────────────────────────────────────────────────────────────────────

  return (
    <div style={{ maxWidth: 1280, margin: "0 auto", padding: "32px 24px 48px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="batch" />

      <Title level={3} style={{ margin: 0 }}>Batch validate</Title>
      <Text type="secondary">
        Pick a path (vertical / page type), load representative URLs, run cataloguing + validation,
        then mark the path Done when satisfied. Manual URL entry is still available below.
      </Text>
      <div className="title-accent" style={{ marginTop: 8, marginBottom: 24 }} />

      {/* Path selector */}
      <Card
        size="small"
        title="Path"
        style={{ marginBottom: 12 }}
        styles={{ body: { padding: "14px 18px" } }}
        extra={
          <Link href="/content/paths" style={{ fontSize: 12 }}>
            View all paths →
          </Link>
        }
      >
        <Space wrap size={16} align="start">
          <Space size={6} align="center">
            <Text type="secondary" style={{ fontSize: 12 }}>Vertical</Text>
            <Select
              size="small"
              showSearch
              placeholder="Select vertical"
              loading={combinationsLoading}
              style={{ minWidth: 180 }}
              value={selectedVertical}
              onChange={(v) => {
                setSelectedVertical(v);
                setSelectedPageType(undefined);
              }}
              options={verticalOptions}
              allowClear
            />
          </Space>
          <Space size={6} align="center">
            <Text type="secondary" style={{ fontSize: 12 }}>Page type</Text>
            <Select
              size="small"
              showSearch
              placeholder={selectedVertical ? "Select page type" : "Pick vertical first"}
              disabled={!selectedVertical}
              style={{ minWidth: 220 }}
              value={selectedPageType}
              onChange={setSelectedPageType}
              options={pageTypeOptions}
              allowClear
            />
          </Space>
          {selectedVertical && selectedPageType && (
            <>
              <Space size={6} align="center">
                <Text type="secondary" style={{ fontSize: 12 }}>Status</Text>
                {(() => {
                  const opt = PATH_STATUS_OPTIONS.find((o) => o.value === pathStatusValue);
                  return <Tag color={opt?.color || "default"}>{opt?.label || pathStatusValue}</Tag>;
                })()}
                {pathStatus?.last_tested_at && (
                  <Tooltip title={`Last tested ${new Date(pathStatus.last_tested_at).toLocaleString()}${pathStatus.last_tested_by ? ` by ${pathStatus.last_tested_by}` : ""}`}>
                    <Text type="secondary" style={{ fontSize: 11 }}>
                      · {new Date(pathStatus.last_tested_at).toLocaleDateString()}
                    </Text>
                  </Tooltip>
                )}
              </Space>
              <Space size={6} align="center">
                <Text type="secondary" style={{ fontSize: 12 }}>Prompt addendum</Text>
                <Tag color={hasExtractAddendum ? "purple" : "default"}>
                  Extract {hasExtractAddendum ? "✓" : "—"}
                </Tag>
                <Tag color={hasValidateAddendum ? "purple" : "default"}>
                  Validate {hasValidateAddendum ? "✓" : "—"}
                </Tag>
                <Button size="small" type="link" onClick={() => openPromptPreview("extract")}>
                  Preview extract prompt
                </Button>
                <Button size="small" type="link" onClick={() => openPromptPreview("validate")}>
                  Preview validate prompt
                </Button>
              </Space>
            </>
          )}
        </Space>
      </Card>

      {/* Path-driven URL loader */}
      {selectedVertical && selectedPageType && (
        <Card
          size="small"
          title={`Load URLs for ${selectedVertical} / ${selectedPageType}`}
          style={{ marginBottom: 12 }}
          styles={{ body: { padding: "14px 18px" } }}
        >
          <Space wrap size={16} align="center">
            <Space size={6} align="center">
              <Text type="secondary" style={{ fontSize: 12 }}>How many</Text>
              <Input
                type="number"
                size="small"
                min={1}
                max={MAX_URLS}
                style={{ width: 80 }}
                value={loadCount}
                onChange={(e) => {
                  const n = parseInt(e.target.value || "0", 10);
                  if (!Number.isNaN(n)) setLoadCount(Math.min(Math.max(n, 1), MAX_URLS));
                }}
              />
            </Space>
            <Space size={6} align="center">
              <Text type="secondary" style={{ fontSize: 12 }}>Source</Text>
              <Select
                size="small"
                value={loadBucket}
                onChange={(v) => setLoadBucket(v)}
                style={{ minWidth: 160 }}
                options={[
                  { value: "all", label: "Any" },
                  { value: "uncatalogued", label: "Uncatalogued only" },
                  { value: "catalogued", label: "Already catalogued" },
                ]}
              />
            </Space>
            <Button
              type="primary"
              className="gradient-btn"
              size="small"
              onClick={handleLoadPathUrls}
              disabled={loading || validating}
            >
              Load {loadCount} URLs into batch
            </Button>
          </Space>
        </Card>
      )}

      {/* Input card */}
      <Card size="small" style={{ marginBottom: 16 }} styles={{ body: { padding: "14px 18px" } }}>
        <div style={{ display: "flex", justifyContent: "flex-end", marginBottom: 8 }}>
          <Button
            size="small"
            icon={<UnorderedListOutlined />}
            onClick={() => setPickerOpen(true)}
            disabled={loading || validating}
          >
            Pick URLs from catalogue
          </Button>
        </div>
        <Input.TextArea
          rows={6}
          placeholder={"https://www.forbes.com/advisor/...\nhttps://www.forbes.com/health/...\n(one URL per line, max " + MAX_URLS + ")"}
          value={urlText}
          onChange={(e) => setUrlText(e.target.value)}
          disabled={loading || validating}
        />
        {/* Model selectors */}
        <Space size={16} wrap style={{ marginTop: 10 }}>
          <Space size={6} align="center">
            <Text type="secondary" style={{ fontSize: 12 }}>Catalogue model</Text>
            <Select
              size="small"
              value={catalogueModel}
              onChange={setCatalogueModel}
              disabled={loading || validating}
              style={{ minWidth: 140 }}
              options={MODEL_OPTIONS}
            />
          </Space>
          <Space size={6} align="center">
            <Text type="secondary" style={{ fontSize: 12 }}>Validation model</Text>
            <Select
              size="small"
              value={validationModel}
              onChange={setValidationModel}
              disabled={loading || validating}
              style={{ minWidth: 140 }}
              options={MODEL_OPTIONS}
            />
          </Space>
          <Tooltip title="Models are passed straight through to OpenAI. Catalogue model handles text extraction from HTML. Validation model is the vision model that compares cards to a screenshot — pick one with image input support.">
            <InfoCircleOutlined style={{ color: "#94a3b8" }} />
          </Tooltip>
        </Space>

        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginTop: 12, flexWrap: "wrap", gap: 12 }}>
          <Space size={12}>
            <Space size={6} align="center">
              <Switch checked={recatalogue} onChange={setRecatalogue} disabled={loading || validating} size="small" />
              <Text style={{ fontSize: 12 }}>Re-catalogue already-catalogued pages</Text>
            </Space>
            {!recatalogue && (
              <Text type="secondary" style={{ fontSize: 11 }}>(existing runs with cards will be reused)</Text>
            )}
          </Space>
          <Space>
            <Button
              type="primary"
              className="gradient-btn"
              icon={<PlayCircleFilled />}
              loading={loading}
              disabled={validating}
              onClick={handleLoad}
            >
              {loading ? "Loading…" : "Load URLs"}
            </Button>
            <Button
              icon={<CheckCircleFilled />}
              loading={validating}
              disabled={loading || stats.loaded === 0}
              onClick={handleValidate}
            >
              {validating ? "Validating…" : "Validate"}
            </Button>
            <Button
              danger
              disabled={loading || validating || rows.length === 0}
              onClick={handleClearBatch}
            >
              Clear batch
            </Button>
          </Space>
        </div>
      </Card>

      {/* Summary */}
      {rows.length > 0 && (
        <Card size="small" style={{ marginBottom: 16 }} styles={{ body: { padding: "14px 18px" } }}>
          <Row gutter={[16, 12]}>
            <Col span={3}><Statistic title="Total" value={stats.total} valueStyle={{ fontSize: 18 }} /></Col>
            <Col span={3}><Statistic title="Loaded" value={stats.loaded} valueStyle={{ fontSize: 18, color: "#16a34a" }} /></Col>
            <Col span={3}><Statistic title="Reused" value={stats.reused} valueStyle={{ fontSize: 18, color: "#2563eb" }} /></Col>
            <Col span={3}><Statistic title="No products" value={stats.noProducts} valueStyle={{ fontSize: 18, color: "#64748b" }} /></Col>
            <Col span={3}><Statistic title="Redirects" value={stats.redirected} valueStyle={{ fontSize: 18, color: "#b45309" }} /></Col>
            <Col span={3}><Statistic title="Unreachable" value={stats.unreachable} valueStyle={{ fontSize: 18, color: "#dc2626" }} /></Col>
            <Col span={3}><Statistic title="Load failed" value={stats.loadFailed} valueStyle={{ fontSize: 18, color: "#dc2626" }} /></Col>
            <Col span={3}><Statistic title="Pass" value={stats.pass} valueStyle={{ fontSize: 18, color: "#16a34a" }} /></Col>
            <Col span={3}><Statistic title="Issues" value={stats.issues} valueStyle={{ fontSize: 18, color: "#d97706" }} /></Col>
            <Col span={3}><Statistic title="Fail" value={stats.fail} valueStyle={{ fontSize: 18, color: "#dc2626" }} /></Col>
          </Row>
        </Card>
      )}

      {/* Aggregated issues summary — paste this to Claude for fixes */}
      {aggregatedCounts.validated > 0 && (
        <Card
          size="small"
          style={{ marginBottom: 16 }}
          styles={{ body: { padding: "14px 18px" } }}
          title={
            <Space size={8}>
              <BulbOutlined style={{ color: "#d97706" }} />
              <Text strong style={{ fontSize: 13 }}>
                Aggregated issues
              </Text>
              <Text type="secondary" style={{ fontSize: 11, fontWeight: 400 }}>
                {aggregatedCounts.problems > 0
                  ? `${aggregatedCounts.problems} of ${aggregatedCounts.validated} validated URL${aggregatedCounts.validated === 1 ? "" : "s"} flagged — copy and paste to Claude to fix`
                  : `all ${aggregatedCounts.validated} validated URL${aggregatedCounts.validated === 1 ? "" : "s"} passed`}
              </Text>
            </Space>
          }
          extra={
            <Button
              size="small"
              icon={<CopyOutlined />}
              disabled={!aggregatedSummary}
              onClick={handleCopySummary}
            >
              Copy summary
            </Button>
          }
        >
          <pre
            style={{
              margin: 0,
              maxHeight: 320,
              overflowY: "auto",
              background: "#0f172a",
              color: "#e2e8f0",
              padding: "12px 14px",
              borderRadius: 6,
              fontSize: 11,
              lineHeight: 1.55,
              fontFamily: "var(--font-geist-mono), ui-monospace, SFMono-Regular, monospace",
              whiteSpace: "pre-wrap",
              wordBreak: "break-word",
            }}
          >
            {aggregatedSummary || "No issues to report."}
          </pre>
        </Card>
      )}

      {/* Table */}
      {rows.length > 0 && (
        <Card size="small" styles={{ body: { padding: 0 } }}>
          <style>{`
            .batch-row-redirected td { background: #fffbeb !important; }
            .batch-row-unreachable td { background: #fff1f0 !important; }
            .batch-row-load-failed td { background: #fef2f2 !important; }
          `}</style>
          <Table<Row>
            dataSource={rows}
            columns={columns}
            rowKey={(r) => r.url}
            pagination={false}
            size="small"
            rowClassName={(r) => {
              if (r.status === "redirected") return "batch-row-redirected";
              if (r.status === "unreachable") return "batch-row-unreachable";
              if (r.status === "load_failed") return "batch-row-load-failed";
              return "";
            }}
            onRow={(record) => ({
              onClick: () => {
                if (record.status === "pending" || record.status === "looking_up" || record.status === "extracting" || record.status === "validating") return;
                setDrawerRow(record);
              },
              style: { cursor: "pointer" },
            })}
          />
        </Card>
      )}

      <DetailsDrawer row={drawerRow} onClose={() => setDrawerRow(null)} />

      {/* Path-status card — only shown when a full path is selected */}
      {selectedVertical && selectedPageType && (
        <Card
          size="small"
          title={`Status — ${selectedVertical} / ${selectedPageType}`}
          style={{ marginTop: 16 }}
          styles={{ body: { padding: "14px 18px" } }}
        >
          <Space direction="vertical" size={10} style={{ width: "100%" }}>
            <Text type="secondary" style={{ fontSize: 12 }}>
              After running cataloguing + validation, jot down observations and mark this path's status.
              "Done" means the prompt is producing acceptable results for this path. "Needs work" means
              you've identified an extraction issue that warrants an addendum.
            </Text>
            <Input.TextArea
              rows={3}
              placeholder="Notes — what looked off, what worked, what to revisit"
              value={pathNotes}
              onChange={(e) => setPathNotes(e.target.value)}
              disabled={pathStatusLoading}
            />
            <Space wrap>
              {PATH_STATUS_OPTIONS.map((opt) => (
                <Button
                  key={opt.value}
                  size="small"
                  type={pathStatusValue === opt.value ? "primary" : "default"}
                  onClick={() => handlePathStatusSave(opt.value)}
                  disabled={pathStatusLoading}
                >
                  Mark as {opt.label}
                </Button>
              ))}
            </Space>
            {pathStatus?.updated_at && (
              <Text type="secondary" style={{ fontSize: 11 }}>
                Last updated {new Date(pathStatus.updated_at).toLocaleString()}
                {pathStatus.last_tested_by ? ` by ${pathStatus.last_tested_by}` : ""}
              </Text>
            )}
          </Space>
        </Card>
      )}

      <Modal
        open={promptPreviewOpen}
        title={`Resolved ${promptPreviewKind} prompt`}
        width={900}
        footer={null}
        onCancel={() => setPromptPreviewOpen(false)}
        destroyOnHidden
      >
        {promptPreviewLoading ? (
          <Text type="secondary">Loading…</Text>
        ) : (
          <Space direction="vertical" size={10} style={{ width: "100%" }}>
            {promptPreviewMeta && (
              <Space wrap size={6}>
                <Text type="secondary" style={{ fontSize: 12 }}>Matched path:</Text>
                <Tag color={promptPreviewMeta.matched_path.page_type === "*" && promptPreviewMeta.matched_path.vertical === "*" ? "default" : "purple"}>
                  page_type={promptPreviewMeta.matched_path.page_type}
                </Tag>
                <Tag color={promptPreviewMeta.matched_path.page_type === "*" && promptPreviewMeta.matched_path.vertical === "*" ? "default" : "purple"}>
                  vertical={promptPreviewMeta.matched_path.vertical}
                </Tag>
                {promptPreviewMeta.addendum === null && (
                  <Text type="secondary" style={{ fontSize: 12 }}>
                    (no addendum — BASE prompt only)
                  </Text>
                )}
              </Space>
            )}
            <pre
              style={{
                background: "#0f172a",
                color: "#e2e8f0",
                padding: "14px 16px",
                borderRadius: 6,
                fontSize: 12,
                lineHeight: 1.55,
                fontFamily: "var(--font-geist-mono), ui-monospace, monospace",
                whiteSpace: "pre-wrap",
                wordBreak: "break-word",
                maxHeight: 520,
                overflowY: "auto",
              }}
            >
              {promptPreviewText}
            </pre>
          </Space>
        )}
      </Modal>

      <Modal
        open={pickerOpen}
        title="Pick URLs from the catalogue"
        width={920}
        onCancel={() => setPickerOpen(false)}
        onOk={handlePickerAddSelected}
        okText={`Add ${pickerSelectedKeys.length} URL${pickerSelectedKeys.length === 1 ? "" : "s"} to batch`}
        okButtonProps={{ disabled: pickerSelectedKeys.length === 0 }}
        destroyOnHidden
      >
        <Space direction="vertical" size={10} style={{ width: "100%" }}>
          <Input
            allowClear
            placeholder="Search URL"
            prefix={<SearchOutlined />}
            value={pickerSearch}
            onChange={(e) => setPickerSearch(e.target.value)}
          />
          <Text type="secondary" style={{ fontSize: 12 }}>
            Sorted by most recently catalogued. Pages with a successful run show as
            <Tag color="green" style={{ marginInlineStart: 6, marginInlineEnd: 4 }}>catalogued</Tag>
            — those will be reused when you click Load URLs. Untried pages will be
            extracted fresh.
          </Text>
          <Table<PickerItem>
            rowKey={(r) => r.url}
            size="small"
            loading={pickerLoading}
            dataSource={pickerItems}
            scroll={{ y: 420 }}
            pagination={{ pageSize: 50, showSizeChanger: false, size: "small" }}
            rowSelection={{
              selectedRowKeys: pickerSelectedKeys,
              onChange: setPickerSelectedKeys,
            }}
            columns={[
              {
                title: "URL",
                dataIndex: "url",
                key: "url",
                render: (u: string) => (
                  <Text style={{ fontSize: 12, wordBreak: "break-all" }}>{u}</Text>
                ),
              },
              {
                title: "Status",
                dataIndex: "status",
                key: "status",
                width: 120,
                render: (s: PickerItem["status"]) => {
                  if (s === "catalogued") return <Tag color="green">Catalogued</Tag>;
                  if (s === "failed") return <Tag color="red">Failed</Tag>;
                  return <Tag>Untried</Tag>;
                },
              },
              {
                title: "Last catalogued",
                dataIndex: "latest_run_at",
                key: "latest_run_at",
                width: 160,
                render: (d: string | null) => {
                  if (!d) return <Text type="secondary" style={{ fontSize: 12 }}>—</Text>;
                  const dt = new Date(d);
                  if (isNaN(dt.getTime())) return <Text type="secondary" style={{ fontSize: 12 }}>—</Text>;
                  return <Text style={{ fontSize: 12 }}>{dt.toLocaleString(undefined, { dateStyle: "short", timeStyle: "short" })}</Text>;
                },
              },
            ]}
          />
        </Space>
      </Modal>
    </div>
  );
}

// ─── details drawer ─────────────────────────────────────────────────────────

function DetailsDrawer({ row, onClose }: { row: Row | null; onClose: () => void }) {
  if (!row) return null;
  const v = row.validation_full;

  return (
    <Drawer
      open={!!row}
      onClose={onClose}
      title={
        <Space size={8}>
          <Text strong style={{ fontSize: 14 }}>Run details</Text>
          {row.run_id && (
            <a href={`/catalogue/content/runs?run=${row.run_id}`} target="_blank" rel="noreferrer" style={{ fontSize: 11 }}>
              <ExperimentOutlined /> Open full run #{row.run_id} ↗
            </a>
          )}
        </Space>
      }
      width={620}
    >
      <Space direction="vertical" size={12} style={{ width: "100%" }}>
        <Card size="small" styles={{ body: { padding: "10px 14px" } }}>
          <Text type="secondary" style={{ fontSize: 11 }}>URL</Text>
          <div style={{ wordBreak: "break-all", marginTop: 2 }}>
            <a href={row.url} target="_blank" rel="noreferrer" style={{ fontSize: 12 }}>
              <LinkOutlined /> {row.url}
            </a>
          </div>
        </Card>

        {/* Extraction section */}
        <Card size="small" title="Extraction" styles={{ body: { padding: "10px 14px" } }}>
          <Space direction="vertical" size={6} style={{ width: "100%" }}>
            <div>
              <Text type="secondary" style={{ fontSize: 11 }}>Status: </Text>
              {row.status === "redirected" ? (
                <Tag color="gold" style={{ fontWeight: 600 }}>{row.redirect_status || "3xx"} REDIRECT — SKIPPED</Tag>
              ) : row.status === "unreachable" ? (
                <Tag color="volcano" style={{ fontWeight: 600 }}>{row.http_status || "4xx"} UNREACHABLE</Tag>
              ) : row.status === "no_products" ? (
                <Tag>No products on page</Tag>
              ) : row.status === "load_failed" ? (
                <Tag color="red"><CloseCircleFilled /> Failed</Tag>
              ) : (
                <Tag color="green"><CheckCircleFilled /> {row.cards_returned} cards · {row.reused ? "reused" : "freshly extracted"}</Tag>
              )}
            </div>
            {row.status === "redirected" && row.redirect_location && (
              <div>
                <Text type="secondary" style={{ fontSize: 11 }}>Redirects to: </Text>
                <Text style={{ fontSize: 12, wordBreak: "break-all" }}>{row.redirect_location}</Text>
              </div>
            )}
            {row.error && (
              <div style={{ background: "#fef2f2", border: "1px solid #fecaca", borderRadius: 6, padding: 8 }}>
                <Text type="secondary" style={{ fontSize: 11 }}>Error</Text>
                <div style={{ fontSize: 12, color: "#b91c1c", whiteSpace: "pre-wrap", wordBreak: "break-word", marginTop: 2 }}>
                  {row.error}
                </div>
              </div>
            )}
          </Space>
        </Card>

        {/* Validation section */}
        {(v || row.validation_error) && (
          <Card size="small" title="Validation" styles={{ body: { padding: "10px 14px" } }}>
            <Space direction="vertical" size={8} style={{ width: "100%" }}>
              <div>
                <Text type="secondary" style={{ fontSize: 11 }}>Verdict: </Text>
                {v?.verdict === "pass" ? <Tag color="green"><CheckCircleFilled /> Pass</Tag>
                 : v?.verdict === "issues_found" ? <Tag color="orange"><BulbOutlined /> Issues found</Tag>
                 : v?.verdict === "fail" ? <Tag color="red"><CloseCircleFilled /> Fail</Tag>
                 : <Tag color="red">Failed to validate</Tag>}
                {v?.confidence !== undefined && (
                  <Text type="secondary" style={{ fontSize: 11, marginLeft: 8 }}>
                    confidence {Math.round((v.confidence || 0) * 100)}%
                  </Text>
                )}
                {v?.duration_ms && (
                  <Text type="secondary" style={{ fontSize: 11, marginLeft: 8 }}>
                    · {(v.duration_ms / 1000).toFixed(1)}s
                  </Text>
                )}
              </div>

              {v?.summary && (
                <div style={{ background: "#f8fafc", border: "1px solid #e2e8f0", borderRadius: 6, padding: 8 }}>
                  <Text style={{ fontSize: 12 }}>{v.summary}</Text>
                </div>
              )}

              {row.validation_error && (
                <div style={{ background: "#fef2f2", border: "1px solid #fecaca", borderRadius: 6, padding: 8 }}>
                  <Text type="secondary" style={{ fontSize: 11 }}>Error</Text>
                  <div style={{ fontSize: 12, color: "#b91c1c", whiteSpace: "pre-wrap", wordBreak: "break-word", marginTop: 2 }}>
                    {row.validation_error}
                  </div>
                </div>
              )}

              {(v?.missing_widgets?.length || 0) > 0 && (
                <div>
                  <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Missing widgets ({v?.missing_widgets?.length})</Divider>
                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                    {v?.missing_widgets?.map((m, idx) => (
                      <div key={`m-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                        <div style={{ fontSize: 11 }}>
                          <Tag style={{ fontSize: 10 }}>{m.type}</Tag>
                          <Text style={{ fontSize: 12 }}>{m.description}</Text>
                        </div>
                        {m.approximate_location && (
                          <Text type="secondary" style={{ fontSize: 11 }}>Location: {m.approximate_location}</Text>
                        )}
                      </div>
                    ))}
                  </Space>
                </div>
              )}

              {(v?.extra_cards?.length || 0) > 0 && (
                <div>
                  <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Extra cards ({v?.extra_cards?.length})</Divider>
                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                    {v?.extra_cards?.map((m, idx) => (
                      <div key={`e-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                        <Tag style={{ fontSize: 10 }}>card #{m.card_index}</Tag>
                        <Text style={{ fontSize: 12 }}>{m.issue}</Text>
                      </div>
                    ))}
                  </Space>
                </div>
              )}

              {(v?.field_issues?.length || 0) > 0 && (
                <div>
                  <Divider plain style={{ margin: "8px 0", fontSize: 11 }}>Field issues ({v?.field_issues?.length})</Divider>
                  <Space direction="vertical" size={4} style={{ width: "100%" }}>
                    {v?.field_issues?.map((m, idx) => (
                      <div key={`f-${idx}`} style={{ background: "#fffbeb", border: "1px solid #fde68a", borderRadius: 6, padding: 8 }}>
                        <div>
                          <Tag style={{ fontSize: 10 }}>card #{m.card_index}</Tag>
                          <Text style={{ fontSize: 12, fontWeight: 600 }}>{m.field}</Text>
                        </div>
                        <div style={{ fontSize: 12, marginTop: 4 }}>
                          <Text type="danger" style={{ fontSize: 12 }}>got: {m.got}</Text>
                          <Text type="secondary" style={{ fontSize: 12, margin: "0 6px" }}>·</Text>
                          <Text type="success" style={{ fontSize: 12 }}>expected: {m.expected}</Text>
                        </div>
                        {m.evidence && <Text type="secondary" style={{ fontSize: 11 }}>{m.evidence}</Text>}
                      </div>
                    ))}
                  </Space>
                </div>
              )}
            </Space>
          </Card>
        )}
      </Space>
    </Drawer>
  );
}
