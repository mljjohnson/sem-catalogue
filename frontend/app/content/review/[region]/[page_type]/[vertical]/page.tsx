"use client";

import "@ant-design/v5-patch-for-react-19";
import React from "react";
import Link from "next/link";
import { useParams, useRouter } from "next/navigation";
import {
  Card,
  Typography,
  Table,
  Tag,
  Space,
  Button,
  Tooltip,
  Input,
  Modal,
  Radio,
  message,
  Drawer,
  Empty,
  Select,
} from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  ReloadOutlined,
  CheckCircleFilled,
  CloseCircleFilled,
  ExclamationCircleFilled,
  PlusOutlined,
  DeleteOutlined,
  LinkOutlined,
  ArrowLeftOutlined,
  PlayCircleFilled,
  EyeOutlined,
  FileSearchOutlined,
} from "@ant-design/icons";
import { NavBar } from "../../../../page";
import { getApiBase } from "@/src/lib/api";

const { Text, Title, Paragraph } = Typography;


// Module-level constants and poll helpers — kept outside React components so
// they are never re-created during renders and cannot cause infinite loops.

const TERMINAL_STATUSES = new Set([
  "complete", "no_data", "failed", "unreachable", "redirected", "cancelled",
]);

const VALIDATION_TERMINAL = new Set(["complete", "failed"]);

function pollUntilDone(runIds: number[], onDone: () => void): void {
  if (runIds.length === 0) return;
  let attempts = 0;
  const MAX_ATTEMPTS = 72; // ~6 minutes at 5 s intervals
  const t = setInterval(async () => {
    attempts++;
    try {
      const res = await fetch(
        `${getApiBase()}/content-api/runs/by-ids?ids=${runIds.join(",")}`,
      );
      const data = await res.json();
      const runs: Array<{ id: number; status: string }> = data.runs || [];
      const allDone = runIds.every((id) => {
        const r = runs.find((run) => run.id === id);
        return r && TERMINAL_STATUSES.has(r.status);
      });
      if (allDone || attempts >= MAX_ATTEMPTS) {
        clearInterval(t);
        onDone();
      }
    } catch {
      if (attempts >= MAX_ATTEMPTS) clearInterval(t);
    }
  }, 5000);
}

function pollValidationDone(runIds: number[], onDone: () => void): void {
  if (runIds.length === 0) return;
  let attempts = 0;
  const MAX_ATTEMPTS = 72; // ~6 minutes at 5 s intervals
  const t = setInterval(async () => {
    attempts++;
    try {
      const res = await fetch(
        `${getApiBase()}/content-api/runs/by-ids?ids=${runIds.join(",")}`,
      );
      const data = await res.json();
      const runs: Array<{ id: number; validation_status: string | null }> = data.runs || [];
      const allDone = runIds.every((id) => {
        const r = runs.find((run) => run.id === id);
        return r && r.validation_status != null && VALIDATION_TERMINAL.has(r.validation_status);
      });
      if (allDone || attempts >= MAX_ATTEMPTS) {
        clearInterval(t);
        onDone();
      }
    } catch {
      if (attempts >= MAX_ATTEMPTS) clearInterval(t);
    }
  }, 5000);
}

type StageItem = {
  id: number;
  url: string;
  page_id: string | null;
  added_at: string | null;
  added_by: string | null;
  notes: string | null;
  catalogued: boolean;
  catalog_status: string | null;
  // Extra debug fields surfaced by `_stage_status_for_runs` so the
  // Catalogued chip can distinguish soft-404 / redirect / unreachable.
  catalog_http_status: number | null;
  catalog_soft_404: boolean;
  catalog_redirect_location: string | null;
  catalog_redirect_status: number | null;
  validated: boolean;
  validation_verdict: "pass" | "issues_found" | "fail" | null;
  reviewed: boolean;
  review_status: "pass" | "needs_work" | "fail" | null;
  review_status_any: "pass" | "needs_work" | "fail" | null;
  reviewed_by_any: string | null;
  latest_run_id: number | null;
  latest_run_at: string | null;
  latest_cards: number | null;
  run_count: number;
};

type PathStatus = "untested" | "in_progress" | "done" | "needs_work";

type PathDetail = {
  page_type: string;
  vertical: string;
  pool_size: number;
  items: StageItem[];
  path_status: {
    status: PathStatus;
    notes: string | null;
    last_tested_at: string | null;
    last_tested_by: string | null;
  };
};

const MODEL_OPTIONS = [
  { value: "gpt-5.5", label: "gpt-5.5" },
  { value: "gpt-5.4", label: "gpt-5.4" },
  { value: "gpt-5.4-mini", label: "gpt-5.4-mini" },
  { value: "gpt-4.1", label: "gpt-4.1 (default)" },
  { value: "gpt-4o", label: "gpt-4o" },
  { value: "gpt-4", label: "gpt-4" },
];

// Stage indicator chip — shows tick/cross/dash for one of the three stages.
function StageChip({
  label,
  state,
  detail,
}: {
  label: string;
  state: "done" | "partial" | "warn" | "fail" | "empty";
  detail?: string;
}) {
  const cfg: Record<typeof state, { bg: string; border: string; color: string; icon: React.ReactNode }> = {
    done:    { bg: "#f0fdf4", border: "#bbf7d0", color: "#16a34a", icon: <CheckCircleFilled /> },
    partial: { bg: "#eff6ff", border: "#bfdbfe", color: "#2563eb", icon: <CheckCircleFilled /> },
    warn:    { bg: "#fffbeb", border: "#fde68a", color: "#b45309", icon: <ExclamationCircleFilled /> },
    fail:    { bg: "#fef2f2", border: "#fecaca", color: "#b91c1c", icon: <CloseCircleFilled /> },
    empty:   { bg: "#f8fafc", border: "#e2e8f0", color: "#94a3b8", icon: <span style={{ fontSize: 11 }}>—</span> },
  } as const;
  const c = cfg[state];
  return (
    <Tooltip title={detail || label}>
      <span style={{
        display: "inline-flex", alignItems: "center", gap: 4,
        background: c.bg, border: `1px solid ${c.border}`, color: c.color,
        borderRadius: 6, padding: "1px 7px", fontSize: 11, fontWeight: 600,
        whiteSpace: "nowrap",
      }}>
        {c.icon}
        {label}
      </span>
    </Tooltip>
  );
}

function urlLabel(url: string): string {
  try {
    const u = new URL(url);
    return u.hostname.replace(/^www\./, "") + u.pathname;
  } catch {
    return url;
  }
}

type Region = "us" | "uk" | "ca" | "au";

const REGION_COLORS: Record<Region, { bg: string; border: string; color: string }> = {
  us: { bg: "#eff6ff", border: "#bfdbfe", color: "#1d4ed8" },
  uk: { bg: "#fdf4ff", border: "#f5d0fe", color: "#a21caf" },
  ca: { bg: "#fff7ed", border: "#fed7aa", color: "#c2410c" },
  au: { bg: "#ecfdf5", border: "#a7f3d0", color: "#047857" },
};

const REGION_LABELS: Record<Region, string> = { us: "US", uk: "UK", ca: "CA", au: "AU" };

function isValidRegion(r: string): r is Region {
  return r === "us" || r === "uk" || r === "ca" || r === "au";
}

// ── ReviewForm ────────────────────────────────────────────────────────────────
// Isolated form component so that typing in the Notes TextArea only re-renders
// this small subtree rather than the entire 1000+ line parent component.

interface ReviewFormHandle {
  getValues: () => { status: string; notes: string; reviewer: string };
}

interface ReviewFormProps {
  initialStatus: string;
  reviewItem: StageItem | null;
  bulkReviewItems: StageItem[] | null;
}

const ReviewForm = React.memo(
  React.forwardRef<ReviewFormHandle, ReviewFormProps>(function ReviewForm(
    { initialStatus, reviewItem, bulkReviewItems },
    ref,
  ) {
    const [status, setStatus] = React.useState(initialStatus);
    const [notes, setNotes] = React.useState("");
    const [reviewer, setReviewer] = React.useState(() => {
      if (typeof window === "undefined") return "";
      return window.localStorage.getItem("content-reviewer") || "";
    });

    // Re-initialise status whenever the modal is opened for a new item.
    React.useEffect(() => {
      setStatus(initialStatus);
      setNotes("");
    }, [initialStatus, reviewItem, bulkReviewItems]);

    const persistReviewer = (name: string) => {
      setReviewer(name);
      if (typeof window !== "undefined") {
        window.localStorage.setItem("content-reviewer", name);
      }
    };

    React.useImperativeHandle(ref, () => ({
      getValues: () => ({ status, notes, reviewer }),
    }));

    return (
      <Space direction="vertical" style={{ width: "100%" }} size={12}>
        {bulkReviewItems ? (
          <div>
            <Text type="secondary" style={{ fontSize: 11, display: "block", marginBottom: 6 }}>
              Recording the same verdict + notes against {bulkReviewItems.length}{" "}
              latest run{bulkReviewItems.length === 1 ? "" : "s"}:
            </Text>
            <div style={{
              maxHeight: 140, overflowY: "auto",
              fontSize: 11, color: "#475569",
              background: "#f8fafc", border: "1px solid #e2e8f0",
              borderRadius: 6, padding: "6px 10px",
              fontFamily: "var(--font-geist-mono)",
            }}>
              {bulkReviewItems.map((t) => (
                <div key={t.id} style={{ lineHeight: 1.5 }}>
                  <span style={{ color: "#94a3b8" }}>#{t.latest_run_id}</span>{" "}
                  {urlLabel(t.url)}
                </div>
              ))}
            </div>
          </div>
        ) : reviewItem ? (
          <div>
            <Text type="secondary" style={{ fontSize: 11 }}>
              Reviewing run <b>#{reviewItem.latest_run_id}</b>
              {reviewItem.latest_cards != null && ` · ${reviewItem.latest_cards} cards`}
            </Text>
          </div>
        ) : null}
        <div>
          <Text style={{ fontSize: 12, fontWeight: 600, display: "block", marginBottom: 4 }}>
            Verdict
          </Text>
          <Radio.Group value={status} onChange={(e) => setStatus(e.target.value)}>
            <Radio.Button value="pass">Pass</Radio.Button>
            <Radio.Button value="needs_work">Needs work</Radio.Button>
            <Radio.Button value="fail">Fail</Radio.Button>
          </Radio.Group>
        </div>
        <div>
          <Text style={{ fontSize: 12, fontWeight: 600, display: "block", marginBottom: 4 }}>
            Notes {bulkReviewItems && <Text type="secondary" style={{ fontSize: 11 }}>(applied to every run above)</Text>}
          </Text>
          <Input.TextArea
            rows={4}
            placeholder="What did you check? Anything wrong?"
            value={notes}
            onChange={(e) => setNotes(e.target.value)}
          />
        </div>
        <div>
          <Text style={{ fontSize: 12, fontWeight: 600, display: "block", marginBottom: 4 }}>
            Reviewer
          </Text>
          <Input
            value={reviewer}
            onChange={(e) => persistReviewer(e.target.value)}
            placeholder="Your name"
          />
        </div>
      </Space>
    );
  }),
);

export default function ReviewPathDetailPage() {
  const params = useParams<{ region: string; page_type: string; vertical: string }>();
  const router = useRouter();
  const rawRegion = decodeURIComponent(params.region || "us").toLowerCase();
  const region: Region = isValidRegion(rawRegion) ? rawRegion : "us";
  const page_type = decodeURIComponent(params.page_type);
  const vertical = decodeURIComponent(params.vertical);
  const pathBase = `${region}/${encodeURIComponent(page_type)}/${encodeURIComponent(vertical)}`;

  const [detail, setDetail] = React.useState<PathDetail | null>(null);
  const [loading, setLoading] = React.useState(true);
  const [working, setWorking] = React.useState(false);
  const [addOpen, setAddOpen] = React.useState(false);
  const [addUrl, setAddUrl] = React.useState("");
  const [addNotes, setAddNotes] = React.useState("");
  const [reviewItem, setReviewItem] = React.useState<StageItem | null>(null);
  // reviewStatus and reviewNotes are now managed inside ReviewForm.
  // initialReviewStatus seeds the form when the modal opens for a specific item.
  const [initialReviewStatus, setInitialReviewStatus] = React.useState<string>("pass");
  const [reviewer, setReviewer] = React.useState("");
  const reviewFormRef = React.useRef<ReviewFormHandle>(null);
  const [model, setModel] = React.useState<string>("gpt-4.1");

  // Path-level notes drawer
  const [pathNotesOpen, setPathNotesOpen] = React.useState(false);
  const [pathNotes, setPathNotes] = React.useState("");
  const [pathStatusSel, setPathStatusSel] = React.useState<PathStatus>("untested");

  // Multi-select for bulk actions. Keyed by pool-row id (StageItem.id).
  const [selectedKeys, setSelectedKeys] = React.useState<React.Key[]>([]);
  // When opening the review modal for a bulk action, this holds the items
  // we'll record verdicts against. Falsy = single-item mode (uses `reviewItem`).
  const [bulkReviewItems, setBulkReviewItems] = React.useState<StageItem[] | null>(null);

  const load = React.useCallback(async () => {
    setLoading(true);
    try {
      const res = await fetch(
        `${getApiBase()}/content-api/review/paths/${pathBase}`,
      );
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const d = (await res.json()) as PathDetail;
      setDetail(d);
      setPathNotes(d.path_status.notes || "");
      setPathStatusSel(d.path_status.status);
    } catch (e) {
      console.error(e);
      message.error("Failed to load path detail");
    } finally {
      setLoading(false);
    }
  }, [page_type, vertical]);

  React.useEffect(() => { load(); }, [load]);

  // Stash the reviewer name in localStorage so the team doesn't have to retype it every action.
  React.useEffect(() => {
    if (typeof window === "undefined") return;
    const saved = window.localStorage.getItem("content-reviewer") || "";
    if (saved) setReviewer(saved);
  }, []);
  const persistReviewer = (name: string) => {
    setReviewer(name);
    if (typeof window !== "undefined") window.localStorage.setItem("content-reviewer", name);
  };

  const handleSeed = async () => {
    if (working) return;
    setWorking(true);
    try {
      const res = await fetch(
        `${getApiBase()}/content-api/review/paths/${pathBase}/seed`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ n: 10, added_by: reviewer || null }),
        },
      );
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      message.success(`Added ${data.added} URLs to the pool`);
      await load();
    } catch (e) {
      console.error(e);
      message.error("Seed failed");
    } finally {
      setWorking(false);
    }
  };

  const handleAddManual = async () => {
    const url = addUrl.trim();
    if (!url) { message.error("Enter a URL"); return; }
    if (!/^https?:\/\//i.test(url)) { message.error("URL must start with http:// or https://"); return; }
    setWorking(true);
    try {
      const res = await fetch(
        `${getApiBase()}/content-api/review/paths/${pathBase}/url`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ url, notes: addNotes || null, added_by: reviewer || null }),
        },
      );
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      message.success(data.created ? "URL added" : "URL was already in the pool");
      setAddUrl("");
      setAddNotes("");
      setAddOpen(false);
      await load();
    } catch (e) {
      console.error(e);
      message.error("Add failed");
    } finally {
      setWorking(false);
    }
  };

  const handleRemove = async (item: StageItem) => {
    Modal.confirm({
      title: "Remove URL from pool?",
      content: (
        <div>
          <Paragraph style={{ marginBottom: 6 }}>
            <Text code>{urlLabel(item.url)}</Text>
          </Paragraph>
          <Text type="secondary" style={{ fontSize: 12 }}>
            This only removes it from the review pool. Existing runs, validation, and human-review
            history stay in the database.
          </Text>
        </div>
      ),
      okText: "Remove",
      okButtonProps: { danger: true },
      onOk: async () => {
        try {
          const res = await fetch(
            `${getApiBase()}/content-api/review/paths/${pathBase}/url?url=${encodeURIComponent(item.url)}`,
            { method: "DELETE" },
          );
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          message.success("Removed");
          await load();
        } catch (e) {
          console.error(e);
          message.error("Remove failed");
        }
      },
    });
  };

  const handleCatalogue = async (item: StageItem) => {
    try {
      const res = await fetch(`${getApiBase()}/content-api/runs/extract`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          url: item.url,
          model,
          page_type,
          vertical,
        }),
      });
      if (!res.ok) {
        const e = await res.json().catch(() => ({}));
        throw new Error(e.detail || `HTTP ${res.status}`);
      }
      const run = await res.json();
      message.info(`Cataloguing queued for ${urlLabel(item.url)}`);
      load(); // Immediate refresh to show "running" status
      pollUntilDone([run.id], load); // Then poll until complete
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      message.error(`Catalogue failed: ${msg}`);
    }
  };

  const handleValidate = async (item: StageItem) => {
    if (!item.latest_run_id) {
      message.error("No run to validate — catalogue first");
      return;
    }
    try {
      const res = await fetch(`${getApiBase()}/content-api/runs/${item.latest_run_id}/validate`, {
        method: "POST",
      });
      if (!res.ok) {
        const e = await res.json().catch(() => ({}));
        throw new Error(e.detail || `HTTP ${res.status}`);
      }
      message.info(`Validating run #${item.latest_run_id}`);
      load(); // Show "running" immediately
      pollValidationDone([item.latest_run_id], load);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      message.error(`Validate failed: ${msg}`);
    }
  };

  const openReview = (item: StageItem) => {
    setInitialReviewStatus(item.review_status || "pass");
    setReviewItem(item);
  };

  const handleSubmitReview = async () => {
    const formValues = reviewFormRef.current?.getValues();
    const formReviewer = formValues?.reviewer ?? "";
    if (!formReviewer.trim()) { message.error("Enter your name first"); return; }
    // Bulk mode: record the same verdict + notes against every selected
    // item's latest run. Single mode: just `reviewItem`.
    const targets = bulkReviewItems ?? (reviewItem ? [reviewItem] : []);
    const reviewable = targets.filter((t) => t.latest_run_id);
    if (reviewable.length === 0) { message.error("Nothing reviewable"); return; }

    const { status: formStatus, notes: formNotes } = formValues ?? { status: "pass", notes: "" };

    try {
      const results = await Promise.allSettled(
        reviewable.map((t) =>
          fetch(`${getApiBase()}/content-api/review/runs/${t.latest_run_id}/human-review`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ status: formStatus, reviewer: formReviewer, notes: formNotes || null }),
          }).then((r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); }),
        ),
      );
      const ok = results.filter((r) => r.status === "fulfilled").length;
      const fail = results.length - ok;
      if (fail === 0) {
        message.success(`Review recorded for ${ok} run${ok === 1 ? "" : "s"}`);
      } else {
        message.warning(`Recorded ${ok}/${results.length} — ${fail} failed`);
      }
      setReviewItem(null);
      setBulkReviewItems(null);
      setSelectedKeys([]);
      await load();
    } catch (e) {
      console.error(e);
      message.error("Review save failed");
    }
  };

  // ── Bulk-action handlers ────────────────────────────────────────────────
  // All bulk handlers operate on the items whose id is in `selectedKeys`.
  // After each op we clear the selection and reload the list.

  const selectedItems = React.useMemo(() => {
    const keySet = new Set(selectedKeys.map(String));
    return (detail?.items || []).filter((it) => keySet.has(String(it.id)));
  }, [selectedKeys, detail]);

  const handleBulkCatalogue = async () => {
    if (selectedItems.length === 0) return;
    // Skip items already mid-catalogue — the extract endpoint is happy to
    // accept duplicates but the user generally doesn't want a second run
    // fired on top of a pending one.
    const targets = selectedItems.filter(
      (i) => i.catalog_status !== "pending" && i.catalog_status !== "running",
    );
    if (targets.length === 0) { message.info("Selection is already cataloguing"); return; }
    setWorking(true);
    try {
      const results = await Promise.allSettled(
        targets.map((t) =>
          fetch(`${getApiBase()}/content-api/runs/extract`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ url: t.url, model, page_type, vertical }),
          }).then(async (r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json(); }),
        ),
      );
      const ok = results.filter((r) => r.status === "fulfilled").length;
      message.info(`Cataloguing queued for ${ok}/${targets.length}`);
      setSelectedKeys([]);
      const runIds = results
        .filter((r): r is PromiseFulfilledResult<{ id: number }> => r.status === "fulfilled")
        .map((r) => r.value.id);
      load(); // Immediate refresh to show "running" statuses
      pollUntilDone(runIds, load); // Then poll until all complete
    } catch (e) {
      console.error(e);
      message.error("Bulk catalogue failed");
    } finally {
      setWorking(false);
    }
  };

  const handleBulkValidate = async () => {
    const targets = selectedItems.filter((i) => i.latest_run_id && i.catalogued);
    if (targets.length === 0) {
      message.error("No selected rows are catalogued — nothing to validate");
      return;
    }
    setWorking(true);
    try {
      const results = await Promise.allSettled(
        targets.map((t) =>
          fetch(`${getApiBase()}/content-api/runs/${t.latest_run_id}/validate`, {
            method: "POST",
          }).then((r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); }),
        ),
      );
      const ok = results.filter((r) => r.status === "fulfilled").length;
      message.info(`Validation queued for ${ok}/${targets.length}`);
      setSelectedKeys([]);
      const runIds = targets
        .filter((_, i) => results[i].status === "fulfilled")
        .map((t) => t.latest_run_id as number);
      load(); // Show "running" immediately
      pollValidationDone(runIds, load);
    } catch (e) {
      console.error(e);
      message.error("Bulk validate failed");
    } finally {
      setWorking(false);
    }
  };

  const openBulkReview = () => {
    const targets = selectedItems.filter((i) => i.latest_run_id);
    if (targets.length === 0) {
      message.error("None of the selected rows have a run yet — catalogue first");
      return;
    }
    setInitialReviewStatus("pass");
    setBulkReviewItems(targets);
  };

  const handleBulkRemove = () => {
    if (selectedItems.length === 0) return;
    Modal.confirm({
      title: `Remove ${selectedItems.length} URL${selectedItems.length === 1 ? "" : "s"} from the pool?`,
      content: (
        <Text type="secondary" style={{ fontSize: 12 }}>
          Existing runs, validation, and human-review history stay in the
          database — only pool membership is removed.
        </Text>
      ),
      okText: "Remove",
      okButtonProps: { danger: true },
      onOk: async () => {
        setWorking(true);
        try {
          const results = await Promise.allSettled(
            selectedItems.map((t) =>
              fetch(
                `${getApiBase()}/content-api/review/paths/${pathBase}/url?url=${encodeURIComponent(t.url)}`,
                { method: "DELETE" },
              ).then((r) => { if (!r.ok) throw new Error(`HTTP ${r.status}`); }),
            ),
          );
          const ok = results.filter((r) => r.status === "fulfilled").length;
          message.success(`Removed ${ok}/${selectedItems.length}`);
          setSelectedKeys([]);
          await load();
        } catch (e) {
          console.error(e);
          message.error("Bulk remove failed");
        } finally {
          setWorking(false);
        }
      },
    });
  };

  const handlePathStatusSave = async () => {
    try {
      const res = await fetch(`${getApiBase()}/content-api/prompts/path-status`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          page_type,
          vertical,
          status: pathStatusSel,
          notes: pathNotes || null,
          tested_by: reviewer || null,
        }),
      });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      message.success("Path status saved");
      setPathNotesOpen(false);
      await load();
    } catch (e) {
      console.error(e);
      message.error("Failed to save path status");
    }
  };

  // Aggregate counts for the header rollup
  const totals = React.useMemo(() => {
    const items = detail?.items || [];
    return {
      catalogued: items.filter((i) => i.catalogued).length,
      validated: items.filter((i) => i.validated).length,
      reviewed: items.filter((i) => i.reviewed).length,
      total: items.length,
    };
  }, [detail]);

  const columns: ColumnsType<StageItem> = [
    {
      title: "URL",
      dataIndex: "url",
      key: "url",
      render: (_: unknown, item: StageItem) => (
        <div>
          <div style={{
            fontFamily: "var(--font-geist-mono)", fontSize: 12, color: "#0f172a",
            wordBreak: "break-all", lineHeight: 1.4,
          }}>
            {urlLabel(item.url)}
          </div>
          <div style={{ marginTop: 3, display: "flex", gap: 10, alignItems: "center" }}>
            <a
              href={item.url} target="_blank" rel="noreferrer"
              style={{ fontSize: 10, color: "#64748b", display: "inline-flex", gap: 3, alignItems: "center" }}
            >
              <LinkOutlined /> open
            </a>
            {item.latest_run_id && (
              <Link
                href={`/content/runs?run=${item.latest_run_id}`}
                style={{ fontSize: 10, color: "#6366f1", display: "inline-flex", gap: 3, alignItems: "center" }}
              >
                <FileSearchOutlined /> run #{item.latest_run_id}
              </Link>
            )}
            {item.run_count > 1 && (
              <span style={{ fontSize: 10, color: "#94a3b8" }}>
                {item.run_count} runs
              </span>
            )}
          </div>
        </div>
      ),
    },
    {
      title: "Catalogued",
      key: "catalogued",
      width: 140,
      render: (_: unknown, item: StageItem) => {
        if (!item.latest_run_id) {
          return <StageChip label="Not run" state="empty" detail="No cataloguing run yet" />;
        }
        if (item.catalog_status === "pending" || item.catalog_status === "running") {
          return <StageChip label="Running" state="partial" detail="Cataloguing in flight" />;
        }
        if (item.catalogued) {
          return (
            <StageChip
              label={`${item.latest_cards} cards`}
              state="done"
              detail={`Run #${item.latest_run_id} · ${item.latest_cards} cards`}
            />
          );
        }
        // Distinct visual states for the non-success outcomes — previously
        // "redirected" and "no_data" both fell through to a generic "No cards"
        // chip, hiding real signal from the reviewer.
        if (item.catalog_status === "redirected") {
          const dest = item.catalog_redirect_location;
          return (
            <StageChip
              label={`${item.catalog_redirect_status || "3xx"} Redirect`}
              state="warn"
              detail={dest ? `Redirects to ${dest}` : "Page redirects elsewhere"}
            />
          );
        }
        if (item.catalog_status === "unreachable") {
          if (item.catalog_soft_404) {
            return (
              <StageChip
                label="404 page"
                state="fail"
                detail={`Not-found template (HTTP ${item.catalog_http_status || "?"})`}
              />
            );
          }
          return (
            <StageChip
              label={`${item.catalog_http_status || "4xx"} Unreachable`}
              state="fail"
              detail={`Page unreachable (HTTP ${item.catalog_http_status || "?"})`}
            />
          );
        }
        if (item.catalog_status === "failed") {
          return <StageChip label="Failed" state="fail" detail="Extraction failed — see run detail" />;
        }
        if (item.catalog_status === "no_data") {
          return <StageChip label="No products" state="warn" detail="Page loaded but had no data-ecom-product nodes" />;
        }
        return <StageChip label="No cards" state="warn" detail={item.catalog_status || ""} />;
      },
    },
    {
      title: "Validated",
      key: "validated",
      width: 140,
      render: (_: unknown, item: StageItem) => {
        if (!item.validated) return <StageChip label="—" state="empty" detail="Not validated" />;
        if (item.validation_verdict === "pass") return <StageChip label="Pass" state="done" />;
        if (item.validation_verdict === "issues_found") return <StageChip label="Issues" state="warn" />;
        if (item.validation_verdict === "fail") return <StageChip label="Fail" state="fail" />;
        return <StageChip label="Complete" state="partial" />;
      },
    },
    {
      title: "Reviewed",
      key: "reviewed",
      width: 140,
      render: (_: unknown, item: StageItem) => {
        if (item.review_status === "pass") return <StageChip label="Approved" state="done" detail={item.reviewed_by_any || ""} />;
        if (item.review_status === "needs_work") return <StageChip label="Needs work" state="warn" detail={item.reviewed_by_any || ""} />;
        if (item.review_status === "fail") return <StageChip label="Failed" state="fail" detail={item.reviewed_by_any || ""} />;
        if (item.review_status_any) {
          return (
            <Tooltip title={`Previously reviewed (${item.review_status_any}) — fresh run unreviewed`}>
              <span><StageChip label="Stale" state="warn" /></span>
            </Tooltip>
          );
        }
        return <StageChip label="—" state="empty" />;
      },
    },
    {
      title: "",
      key: "actions",
      width: 260,
      render: (_: unknown, item: StageItem) => (
        <Space size={4}>
          <Tooltip title="Run cataloguing on this URL">
            <Button
              size="small"
              icon={<PlayCircleFilled />}
              onClick={() => handleCatalogue(item)}
              style={{ fontSize: 11 }}
              disabled={item.catalog_status === "pending" || item.catalog_status === "running"}
            >
              Catalogue
            </Button>
          </Tooltip>
          <Tooltip title={item.latest_run_id ? "Run validation against screenshot" : "Catalogue first"}>
            <Button
              size="small"
              icon={<CheckCircleFilled />}
              onClick={() => handleValidate(item)}
              disabled={!item.latest_run_id || !item.catalogued}
              style={{ fontSize: 11 }}
            >
              Validate
            </Button>
          </Tooltip>
          <Tooltip title={item.latest_run_id ? "Record human review" : "No run to review"}>
            <Button
              size="small"
              icon={<EyeOutlined />}
              onClick={() => openReview(item)}
              disabled={!item.latest_run_id}
              style={{ fontSize: 11 }}
            >
              Review
            </Button>
          </Tooltip>
          <Tooltip title="Remove URL from review pool">
            <Button
              size="small"
              danger
              type="text"
              icon={<DeleteOutlined />}
              onClick={() => handleRemove(item)}
            />
          </Tooltip>
        </Space>
      ),
    },
  ];

  return (
    <div style={{ maxWidth: 1300, margin: "0 auto", padding: "32px 24px 64px", fontFamily: "var(--font-geist-sans)" }}>
      <NavBar active="review" />

      {/* Back bar */}
      <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 16 }}>
        <Button
          icon={<ArrowLeftOutlined />}
          onClick={() => router.push("/content/review")}
          size="small"
        >
          All paths
        </Button>
        <Text type="secondary" style={{ fontSize: 12 }}>
          {REGION_LABELS[region]} · {vertical} / <code>{page_type}</code>
        </Text>
      </div>

      {/* Header */}
      <Card size="small" style={{ marginBottom: 16, borderColor: "#e2e8f0" }} styles={{ body: { padding: "14px 18px" } }}>
        <div style={{ display: "flex", alignItems: "flex-start", justifyContent: "space-between", gap: 16, flexWrap: "wrap" }}>
          <div>
            <Title level={3} style={{ margin: 0, fontSize: 22, display: "inline-flex", alignItems: "center", gap: 10, flexWrap: "wrap" }}>
              <span style={{
                display: "inline-block", fontSize: 12, fontWeight: 700,
                background: REGION_COLORS[region].bg,
                border: `1px solid ${REGION_COLORS[region].border}`,
                color: REGION_COLORS[region].color,
                borderRadius: 6, padding: "2px 10px", letterSpacing: "0.05em",
              }}>
                {REGION_LABELS[region]}
              </span>
              <span>{vertical}</span>
              <span style={{ color: "#cbd5e1", fontWeight: 300 }}>·</span>
              <code style={{ fontSize: 18 }}>{page_type}</code>
            </Title>
            <Text type="secondary" style={{ fontSize: 12 }}>
              {totals.catalogued}/{totals.total} catalogued ·{" "}
              {totals.validated}/{totals.total} validated ·{" "}
              {totals.reviewed}/{totals.total} reviewed
            </Text>
            {detail?.path_status.notes && (
              <Paragraph style={{ marginTop: 6, marginBottom: 0, fontSize: 12, color: "#475569", maxWidth: 720 }}>
                <Text strong style={{ fontSize: 11, color: "#64748b" }}>Notes:</Text>{" "}
                {detail.path_status.notes}
              </Paragraph>
            )}
          </div>
          <Space>
            <Tag color={
              detail?.path_status.status === "done" ? "green" :
              detail?.path_status.status === "in_progress" ? "blue" :
              detail?.path_status.status === "needs_work" ? "red" : "default"
            }>
              {(detail?.path_status.status || "untested").replace("_", " ")}
            </Tag>
            <Button size="small" onClick={() => setPathNotesOpen(true)}>Edit status / notes</Button>
            <Button size="small" icon={<ReloadOutlined />} onClick={load} loading={loading}>Refresh</Button>
          </Space>
        </div>
      </Card>

      {/* Reviewer + model controls */}
      <Card
        size="small"
        style={{ marginBottom: 16, borderColor: "#e2e8f0", background: "#fafbff" }}
        styles={{ body: { padding: "10px 16px" } }}
      >
        <Space size={16} wrap>
          <div>
            <Text style={{ fontSize: 11, color: "#64748b", display: "block", marginBottom: 2 }}>Your name (used on reviews + audit)</Text>
            <Input
              value={reviewer}
              onChange={(e) => persistReviewer(e.target.value)}
              placeholder="e.g. Marcus"
              size="small"
              style={{ width: 200 }}
            />
          </div>
          <div>
            <Text style={{ fontSize: 11, color: "#64748b", display: "block", marginBottom: 2 }}>Model for cataloguing</Text>
            <Select
              value={model}
              onChange={setModel}
              options={MODEL_OPTIONS}
              size="small"
              style={{ width: 180 }}
            />
          </div>
          <div style={{ marginLeft: "auto", display: "flex", gap: 8 }}>
            <Button size="small" icon={<ReloadOutlined />} onClick={handleSeed} loading={working}>
              Seed 10 from content_pages
            </Button>
            <Button size="small" type="primary" icon={<PlusOutlined />} onClick={() => setAddOpen(true)}>
              Add URL
            </Button>
          </div>
        </Space>
      </Card>

      {/* Bulk-action bar — appears when at least one row is selected. */}
      {selectedKeys.length > 0 && (
        <Card
          size="small"
          style={{
            marginBottom: 12,
            borderColor: "#c7d2fe",
            background: "#eef2ff",
          }}
          styles={{ body: { padding: "10px 14px" } }}
        >
          <Space size={10} wrap>
            <Text style={{ fontSize: 12, fontWeight: 600, color: "#4338ca" }}>
              {selectedKeys.length} selected
            </Text>
            <Button
              size="small"
              type="primary"
              icon={<PlayCircleFilled />}
              onClick={handleBulkCatalogue}
              loading={working}
            >
              Catalogue selected
            </Button>
            <Button
              size="small"
              icon={<CheckCircleFilled />}
              onClick={handleBulkValidate}
              loading={working}
              disabled={selectedItems.every((i) => !i.catalogued)}
            >
              Validate selected
            </Button>
            <Button
              size="small"
              icon={<EyeOutlined />}
              onClick={openBulkReview}
              disabled={selectedItems.every((i) => !i.latest_run_id)}
            >
              Review selected
            </Button>
            <Button
              size="small"
              danger
              icon={<DeleteOutlined />}
              onClick={handleBulkRemove}
              loading={working}
            >
              Remove from pool
            </Button>
            <Button
              size="small"
              type="text"
              onClick={() => setSelectedKeys([])}
              style={{ marginLeft: "auto" }}
            >
              Clear selection
            </Button>
          </Space>
        </Card>
      )}

      {/* The pool table */}
      <Card size="small" style={{ borderColor: "#e2e8f0" }} styles={{ body: { padding: 0 } }}>
        {!loading && detail && detail.items.length === 0 ? (
          <div style={{ padding: 32 }}>
            <Empty
              description={
                <span style={{ fontSize: 13, color: "#64748b" }}>
                  No URLs in the pool yet. Click <b>Seed 10 from content_pages</b> to auto-populate,
                  or <b>Add URL</b> to add one manually.
                </span>
              }
            />
          </div>
        ) : (
          <Table<StageItem>
            rowKey={(r) => String(r.id)}
            dataSource={detail?.items || []}
            columns={columns}
            loading={loading}
            size="small"
            pagination={false}
            rowSelection={{
              selectedRowKeys: selectedKeys,
              onChange: setSelectedKeys,
              // Allow selecting every row visible in the table.
              columnWidth: 40,
            }}
          />
        )}
      </Card>

      {/* Add URL modal */}
      <Modal
        open={addOpen}
        onCancel={() => setAddOpen(false)}
        onOk={handleAddManual}
        title="Add URL to review pool"
        okText="Add"
        confirmLoading={working}
        destroyOnHidden
      >
        <Space direction="vertical" style={{ width: "100%" }}>
          <Input
            placeholder="https://www.forbes.com/advisor/..."
            value={addUrl}
            onChange={(e) => setAddUrl(e.target.value)}
            onPressEnter={handleAddManual}
          />
          <Input.TextArea
            placeholder="Notes (optional) — why this URL is in the pool"
            value={addNotes}
            onChange={(e) => setAddNotes(e.target.value)}
            rows={2}
          />
        </Space>
      </Modal>

      {/* Review modal — handles single (reviewItem) AND bulk (bulkReviewItems) */}
      <Modal
        open={!!reviewItem || !!bulkReviewItems}
        onCancel={() => { setReviewItem(null); setBulkReviewItems(null); }}
        onOk={handleSubmitReview}
        title={
          bulkReviewItems
            ? `Bulk review — ${bulkReviewItems.length} run${bulkReviewItems.length === 1 ? "" : "s"}`
            : reviewItem ? `Record review — ${urlLabel(reviewItem.url)}` : ""
        }
        okText="Save review"
        destroyOnHidden
      >
        {(reviewItem || bulkReviewItems) && (
          <ReviewForm
            ref={reviewFormRef}
            initialStatus={initialReviewStatus}
            reviewItem={reviewItem}
            bulkReviewItems={bulkReviewItems}
          />
        )}
      </Modal>

      {/* Path-status drawer */}
      <Drawer
        open={pathNotesOpen}
        onClose={() => setPathNotesOpen(false)}
        title={`Path status — ${vertical} / ${page_type}`}
        width={420}
        extra={<Button type="primary" onClick={handlePathStatusSave}>Save</Button>}
      >
        <Space direction="vertical" style={{ width: "100%" }} size={16}>
          <div>
            <Text style={{ fontSize: 12, fontWeight: 600, display: "block", marginBottom: 6 }}>Status</Text>
            <Radio.Group value={pathStatusSel} onChange={(e) => setPathStatusSel(e.target.value)}>
              <Space direction="vertical">
                <Radio value="untested">Untested</Radio>
                <Radio value="in_progress">In progress</Radio>
                <Radio value="done">Done</Radio>
                <Radio value="needs_work">Needs work</Radio>
              </Space>
            </Radio.Group>
          </div>
          <div>
            <Text style={{ fontSize: 12, fontWeight: 600, display: "block", marginBottom: 6 }}>Notes (shared)</Text>
            <Input.TextArea
              rows={6}
              placeholder="Anything the team should know about this path — known issues, sample edge cases, prompt addendum rationale…"
              value={pathNotes}
              onChange={(e) => setPathNotes(e.target.value)}
            />
          </div>
        </Space>
      </Drawer>
    </div>
  );
}
