from typing import Any, List, Optional

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from app.core.environment import env
from app.core.secrets_loader import bootstrap_secrets

# Local: fetch staging SM into os.environ before Settings reads env.
# ECS: skip SM API when task-def already injected secrets.
_SECRETS_META: dict[str, Any] = bootstrap_secrets()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
    env: Optional[str] = Field(default=None, validation_alias="ENV")

    # Secrets Manager wiring (local only — not app secrets)
    sem_catalogue_secret_id: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices(
            "SEM_CATALOGUE_SECRET_ID", "INNOVATE_SECRET_ID", "TOOL_SECRET_ID"
        ),
    )
    # Set after bootstrap (not from env) — see module attrs below / /healthz
    secrets_loaded: bool = False
    secrets_source: str = "none"
    secrets_error: Optional[str] = None

    # MySQL specific envs
    mysql_host: Optional[str] = Field(default=None, validation_alias="MYSQL_HOST")
    mysql_port: Optional[int] = Field(default=3306, validation_alias="MYSQL_PORT")
    mysql_user: Optional[str] = Field(default=None, validation_alias="MYSQL_USER")
    mysql_password: Optional[str] = Field(default=None, validation_alias="MYSQL_PASSWORD")
    # Not in the daily-task SM JSON — ECS sets this as plain task-def env.
    mysql_database: Optional[str] = Field(default="sem_catalogue", validation_alias="MYSQL_DATABASE")

    # Direct URL fallback (removed - use MYSQL_* or DB_* vars instead)
    database_url: Optional[str] = Field(
        default=None,
        validation_alias="DATABASE_URL",
    )

    # SQLAlchemy connection-pool sizing. Defaults give 30 usable connections
    # (10 persistent + 20 burst), up from SQLAlchemy's stock 5 + 10 = 15, which
    # the concurrent cataloguing batches + SSE progress stream + dashboard
    # aggregation can exhaust ("QueuePool limit ... reached"). Tune via env if a
    # shared RDS needs a lower ceiling.
    # Foreground pool — serves user-facing HTTP requests (workspace, run pages,
    # Approve). Kept reserved/separate from background cataloguing so a queue
    # drain can never starve a click of connections.
    # pool_size = connections kept open even when idle (keep low to stay a light
    # tenant on the shared RDS); max_overflow = extra transient connections for
    # bursts (opened on demand, closed on return). Idle footprint is small;
    # bursts of concurrent user requests get headroom without permanently
    # holding connections.
    db_pool_size: int = Field(default=5, validation_alias="DB_POOL_SIZE")
    db_max_overflow: int = Field(default=15, validation_alias="DB_MAX_OVERFLOW")
    db_pool_timeout: int = Field(default=30, validation_alias="DB_POOL_TIMEOUT")
    # Background pool — the catalogue dispatcher + extraction status writes draw
    # ONLY from here. Capped low on purpose: on a SHARED staging RDS our whole
    # process should stay well under the server's max_connections, and the
    # extraction hot path only needs a connection in brief bursts (each _patch
    # commits and releases). Total ceiling = fg(10) + bg(6) = 16, vs the old 30.
    db_bg_pool_size: int = Field(default=3, validation_alias="DB_BG_POOL_SIZE")
    db_bg_max_overflow: int = Field(default=5, validation_alias="DB_BG_MAX_OVERFLOW")

    # Catalogue queue: how many extractions the background dispatcher keeps in
    # flight at once, per engine. Deterministic is CPU/GIL-bound (0 = auto =
    # cores-1, matching the parse pool); LLM is network-bound (OpenAI). Bumping
    # these past the box's cores / OpenAI rate limits just deepens the queue.
    # Defaults kept deliberately low: throughput here is bounded by the ~350ms
    # DB round-trip (shared RDS over the VPN) and ScrapingBee, NOT local cores,
    # so a high cap just hogs DB connections and starves the UI without going
    # faster. Bump via env on a dedicated prod RDS if needed.
    catalogue_det_concurrency: int = Field(default=6, validation_alias="CATALOGUE_DET_CONCURRENCY")
    catalogue_llm_concurrency: int = Field(default=4, validation_alias="CATALOGUE_LLM_CONCURRENCY")
    scrapingbee_api_key: Optional[str] = Field(
        default=None, validation_alias="SCRAPINGBEE_API_KEY"
    )
    # SEM cataloguing fetches the live page and never reads the S3 archive. The
    # archive is refreshed by a separate crawl and ran months behind on some
    # URLs, so it catalogued retired products and missed hideProduct changes.
    # Set SEM_FETCH_LIVE_ONLY=false to re-enable the archive if ScrapingBee is
    # rate-limiting us badly enough that stale HTML is the lesser evil.
    sem_fetch_live_only: bool = Field(default=True, validation_alias="SEM_FETCH_LIVE_ONLY")
    cors_allow_origins: list[str] | str = Field(
        default=[
            "http://localhost:3009",
            "http://127.0.0.1:3009",
            "https://staging.marketplaceinnovate.co"
        ],
        validation_alias="CORS_ALLOW_ORIGINS",
    )
    openai_api_key: Optional[str] = Field(default=None, validation_alias="OPENAI_API_KEY")
    openai_model: str = Field(default="gpt-4.1")
    # SEM cataloguing engine (the pages_sem_inventory / page_ai_extracts path,
    # NOT the content catalogue): "llm" = OpenAI extraction (original),
    # "deterministic" = pure-DOM extraction (no OpenAI, no screenshot),
    # "auto" = deterministic first, LLM fallback when it finds zero listings
    # (non-Forbes/partner pages lack data-ecom-product markup). Per-call
    # `engine=` args on process_url / the /ai routes override this default.
    sem_extract_engine: str = Field(default="llm", validation_alias="SEM_EXTRACT_ENGINE")
    # Validation/QA checkers run on a stronger model than extraction: the
    # validator is the only safety signal in the goldenless regime, so a weaker
    # model's false flags would directly poison the auto-fix loop. Shared by the
    # screenshot (vision) and HTML checkers.
    openai_validation_model: str = Field(default="gpt-5.5", validation_alias="OPENAI_VALIDATION_MODEL")

    # Airtable integration
    airtable_pat: Optional[str] = Field(default=None, validation_alias="AIRTABLE_PAT")
    airtable_base_id: Optional[str] = Field(default=None, validation_alias="AIRTABLE_BASE_ID")
    airtable_table_id: Optional[str] = Field(default=None, validation_alias="AIRTABLE_TABLE_ID")
    airtable_view_id: Optional[str] = Field(default=None, validation_alias="AIRTABLE_VIEW_ID")
    airtable_view_id_2: Optional[str] = Field(default=None, validation_alias="AIRTABLE_VIEW_ID_2")  # For page status updates
    airtable_pg_table_id: Optional[str] = Field(default=None, validation_alias="AIRTABLE_PG_TABLE_ID")  # Page Groups table
    airtable_seo_base_id: Optional[str] = Field(default=None, validation_alias="AIRTABLE_SEO_BASE_ID")  # SEO / Content Catalogue base (different from SEM)
    airtable_seo_table_id: Optional[str] = Field(default=None, validation_alias="AIRTABLE_SEO_TABLE_ID")  # SEO / Content Catalogue table
    
    # Crawler API integration
    crawler_api_token: Optional[str] = Field(default=None, validation_alias="CRAWLER_API_TOKEN")

    # Partner Hub API (for combined list-pages)
    partners_hub_access_token: Optional[str] = Field(default=None, validation_alias="PARTNERS_HUB_ACCESS_TOKEN")

    # Product Catalog API (GraphQL - product data, ratings, affiliate URLs).
    # The live production key is PROD_CAT_API_KEY; the older PROD_CAT key is
    # dead (401) but kept as a fallback so existing .env files don't break.
    prod_cat_api_key: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices("PROD_CAT_API_KEY", "PROD_CAT"),
    )

    # Optional: server-to-server admin actions (e.g. curl to staging) without browser OIDC
    admin_api_token: Optional[str] = Field(default=None, validation_alias="ADMIN_API_TOKEN")
    
    # Google Cloud / BigQuery integration
    google_application_credentials: Optional[str] = Field(default=None, validation_alias="GOOGLE_APPLICATION_CREDENTIALS")
    google_cloud_project: Optional[str] = Field(default=None, validation_alias="GOOGLE_CLOUD_PROJECT")
    
    # Google Ads API (A7) — prefer SM/env keys; see google_ads_client.py
    # Also accepts GOOGLE_ADS_* official SDK names via the same loader.
    google_ads_developer_token: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("DEVELOPER_TOKEN", "GOOGLE_ADS_DEVELOPER_TOKEN")
    )
    google_ads_client_id: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("CLIENT_ID", "GOOGLE_ADS_CLIENT_ID")
    )
    google_ads_client_secret: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("CLIENT_SECRET", "GOOGLE_ADS_CLIENT_SECRET")
    )
    google_ads_refresh_token: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("REFRESH_TOKEN", "GOOGLE_ADS_REFRESH_TOKEN")
    )
    google_ads_login_customer_id: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("LOGIN_CUSTOMER_ID", "GOOGLE_ADS_LOGIN_CUSTOMER_ID")
    )
    google_ads_use_proto_plus: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("USE_PROTO_PLUS", "GOOGLE_ADS_USE_PROTO_PLUS")
    )

    # AWS S3 integration
    aws_region: Optional[str] = Field(default="us-east-1", validation_alias="AWS_REGION")
    aws_s3_endpoint_url: Optional[str] = Field(default=None, validation_alias="AWS_S3_ENDPOINT_URL")
    aws_access_key_id: Optional[str] = Field(default=None, validation_alias="AWS_ACCESS_KEY_ID")
    aws_secret_access_key: Optional[str] = Field(default=None, validation_alias="AWS_SECRET_ACCESS_KEY")
    aws_session_token: Optional[str] = Field(default=None, validation_alias="AWS_SESSION_TOKEN")
    s3_archive_bucket: Optional[str] = Field(default="prod-fa-crawler", validation_alias="S3_ARCHIVE_BUCKET")


settings = Settings(
    secrets_loaded=bool(_SECRETS_META.get("loaded")),
    secrets_source=str(_SECRETS_META.get("source") or "none"),
    secrets_error=_SECRETS_META.get("error"),
)

if isinstance(settings.cors_allow_origins, str):
    settings.cors_allow_origins = [
        o.strip() for o in settings.cors_allow_origins.split(",") if o.strip()
    ]

# Build database URL from MySQL environment variables
def _build_mysql_url() -> Optional[str]:
    if all([settings.mysql_host, settings.mysql_user, settings.mysql_password, settings.mysql_database]):
        port_part = f":{settings.mysql_port}" if settings.mysql_port else ""
        return f"mysql+pymysql://{settings.mysql_user}:{settings.mysql_password}@{settings.mysql_host}{port_part}/{settings.mysql_database}"
    return None

_mysql_url = _build_mysql_url()

if _mysql_url:
    settings.database_url = _mysql_url
elif settings.database_url:
    # Use DATABASE_URL if provided
    pass
else:
    raise ValueError(
        "No database configuration found. Need MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD "
        "(from Secrets Manager or .env). MYSQL_DATABASE defaults to 'sem_catalogue'. "
        f"secrets_source={_SECRETS_META.get('source')!r} "
        f"secrets_error={_SECRETS_META.get('error')!r}"
    )

# Normalize CORS origins: drop trailing slashes and whitespace
settings.cors_allow_origins = [o.rstrip("/") for o in settings.cors_allow_origins]
