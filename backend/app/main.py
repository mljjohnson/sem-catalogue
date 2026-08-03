"""SEM Catalogue FastAPI application."""
# NOTE: uvicorn --reload does NOT respawn a worker that dies without a file
# change; if :8000 stops accepting with the reload master alive, save any
# watched .py file (or restart bin/launch) to force a respawn.

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import logging
from sqlalchemy import inspect, text

from app.core.config import settings
from app.api.routes import router as api_router
from app.api.routes_content import router as content_router
from app.api.routes_content_beta import router as content_beta_router
from app.api.routes_regression import router as regression_router
from app.api.routes_vision import router as vision_router
from app.api.routes_websearch import router as websearch_router
from app.api.routes_workspace import router as workspace_router
from app.api.routes_improve import router as improve_router
from app.api.routes_inventory import router as inventory_router
from app.api.routes_mentions import router as mentions_router
from app.api.admin_scripts import router as admin_scripts_router
from app.api.routes_migration import router as migration_router
from app.models.db import engine
from app.models.tables import Base

logger = logging.getLogger(__name__)


def check_and_create_tables():
    """Check if all required tables exist and create them if missing."""
    try:
        # Import all models to ensure they're registered with Base
        from app.models.tables import (
            PageSEMInventory,
            PageBrand,
            Product,
            PageProduct,
            PageAIExtract,
            PageView,
            SemEngineTrial,
            AdminUser,
            ContentPage,
            ContentPageExtract,
            ContentListing,
            ContentBetaRun,
            ContentExclusionRule,
        )
        from app.models.page_groups import PageGroupLink
        from app.models.task_logs import TaskLog
        from app.models.daily_tasks_control import DailyTasksControl
        
        # Get inspector to check existing tables
        inspector = inspect(engine)
        existing_tables = set(inspector.get_table_names())
        
        # Define all required tables
        required_tables = {
            "pages_sem_inventory",
            "page_brands",
            "products",
            "page_products",
            "page_ai_extracts",
            "page_views",
            "admin_users",
            "page_group_links",
            "task_logs",
            "content_pages",
            "content_page_extracts",
            "content_listings",
            "content_beta_runs",
            "content_exclusion_rules",
            "daily_tasks_control",
            "user_preferences",
            "sem_engine_trials",
        }
        
        # Find missing tables
        missing_tables = required_tables - existing_tables
        
        if missing_tables:
            logger.info(f"Creating missing tables: {missing_tables}")
            
            # Create all tables (SQLAlchemy will only create missing ones)
            # All models use the same Base, so this will create all registered tables
            Base.metadata.create_all(engine, checkfirst=True)
            
            # Create indexes that aren't defined in __table_args__
            # Note: Indexes defined in __table_args__ are created automatically by SQLAlchemy
            # But PageView model doesn't have __table_args__, so we create them manually
            with engine.begin() as conn:
                dialect = engine.dialect.name
                
                # Create indexes for page_views if table was just created
                if "page_views" in missing_tables:
                    try:
                        indexes_to_create = [
                            ("idx_page_id", "page_views(page_id)"),
                            ("idx_viewed_at", "page_views(viewed_at)"),
                            ("idx_user_email", "page_views(user_email)"),
                            ("idx_page_id_viewed_at", "page_views(page_id, viewed_at)")
                        ]
                        
                        for idx_name, idx_def in indexes_to_create:
                            try:
                                if dialect == "mysql":
                                    # MySQL: Check if index exists first
                                    result = conn.execute(text(f"""
                                        SELECT COUNT(*) FROM information_schema.statistics 
                                        WHERE table_schema = DATABASE() 
                                        AND table_name = 'page_views' 
                                        AND index_name = '{idx_name}'
                                    """))
                                    if result.scalar() == 0:
                                        conn.execute(text(f"CREATE INDEX {idx_name} ON {idx_def}"))
                                else:
                                    # SQLite: Use IF NOT EXISTS
                                    conn.execute(text(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {idx_def}"))
                            except Exception as idx_e:
                                # Index might already exist, ignore
                                logger.debug(f"Index {idx_name} may already exist: {idx_e}")
                    except Exception as e:
                        logger.warning(f"Failed to create indexes for page_views: {e}")
                
                # Note: page_group_links indexes are defined in __table_args__, 
                # so SQLAlchemy will create them automatically
            
            logger.info(f"✅ Successfully created {len(missing_tables)} missing table(s)")
        else:
            logger.info("✅ All required tables exist")
            
    except Exception as e:
        logger.error(f"❌ Failed to check/create tables: {e}", exc_info=True)
        # Don't raise - allow app to start even if table creation fails
        # This is important for production where tables might be managed externally


def ensure_content_page_columns():
    """Add columns introduced after content_pages first shipped.

    create_all() only creates missing TABLES, never alters existing ones, so new
    columns on a table that already exists must be added explicitly. Idempotent:
    we inspect the live columns and ADD only what's missing. Works on both MySQL
    and SQLite (both support ADD COLUMN with a default).
    """
    try:
        inspector = inspect(engine)
        if "content_pages" not in set(inspector.get_table_names()):
            return  # fresh DB: create_all already built it with all columns
        existing = {c["name"] for c in inspector.get_columns("content_pages")}
        # column name -> DDL type/default fragment
        wanted = {
            "excluded": "BOOLEAN NOT NULL DEFAULT 0",
            "excluded_reason": "VARCHAR(255) NULL",
            "excluded_at": "DATETIME NULL",
            "is_indexable": "BOOLEAN NULL",
            "indexable_checked_at": "DATETIME NULL",
            "indexable_source": "VARCHAR(32) NULL",
        }
        to_add = {c: ddl for c, ddl in wanted.items() if c not in existing}
        if not to_add:
            return
        with engine.begin() as conn:
            for col, ddl in to_add.items():
                conn.execute(text(f"ALTER TABLE content_pages ADD COLUMN {col} {ddl}"))
                logger.info(f"Added content_pages.{col}")
    except Exception as e:  # noqa: BLE001
        logger.error(f"❌ Failed to ensure content_pages columns: {e}", exc_info=True)


def ensure_content_beta_columns():
    """Add columns introduced after content_beta_runs first shipped.

    Same idempotent ADD-COLUMN pattern as ensure_content_page_columns: inspect
    live columns, add only what's missing. Works on MySQL and SQLite.
    """
    try:
        inspector = inspect(engine)
        if "content_beta_runs" not in set(inspector.get_table_names()):
            return  # fresh DB: create_all already built it with all columns
        existing = {c["name"] for c in inspector.get_columns("content_beta_runs")}
        wanted = {
            # Full DOM-harvested contexts sent to the LLM (one per context_number).
            "contexts": "JSON NULL",
        }
        to_add = {c: ddl for c, ddl in wanted.items() if c not in existing}
        if not to_add:
            return
        with engine.begin() as conn:
            for col, ddl in to_add.items():
                conn.execute(text(f"ALTER TABLE content_beta_runs ADD COLUMN {col} {ddl}"))
                logger.info(f"Added content_beta_runs.{col}")
    except Exception as e:  # noqa: BLE001
        logger.error(f"❌ Failed to ensure content_beta_runs columns: {e}", exc_info=True)


def ensure_page_views_columns():
    """Add columns introduced after page_views first shipped (e.g. route_path)."""
    try:
        inspector = inspect(engine)
        if "page_views" not in set(inspector.get_table_names()):
            return
        existing = {c["name"] for c in inspector.get_columns("page_views")}
        wanted = {
            "route_path": "VARCHAR(512) NULL",
        }
        to_add = {c: ddl for c, ddl in wanted.items() if c not in existing}
        if not to_add:
            return
        dialect = engine.dialect.name
        with engine.begin() as conn:
            for col, ddl in to_add.items():
                conn.execute(text(f"ALTER TABLE page_views ADD COLUMN {col} {ddl}"))
                logger.info(f"Added page_views.{col}")
            if "route_path" in to_add:
                try:
                    if dialect == "mysql":
                        result = conn.execute(text("""
                            SELECT COUNT(*) FROM information_schema.statistics
                            WHERE table_schema = DATABASE()
                            AND table_name = 'page_views'
                            AND index_name = 'idx_page_views_route_path'
                        """))
                        if result.scalar() == 0:
                            conn.execute(text(
                                "CREATE INDEX idx_page_views_route_path ON page_views(route_path)"
                            ))
                    else:
                        conn.execute(text(
                            "CREATE INDEX IF NOT EXISTS idx_page_views_route_path "
                            "ON page_views(route_path)"
                        ))
                except Exception as idx_e:
                    logger.debug(f"Index idx_page_views_route_path may already exist: {idx_e}")
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to ensure page_views columns: {e}", exc_info=True)


def ensure_page_ai_extract_columns():
    """Add columns introduced after page_ai_extracts first shipped."""
    try:
        inspector = inspect(engine)
        if "page_ai_extracts" not in set(inspector.get_table_names()):
            return
        existing = {c["name"] for c in inspector.get_columns("page_ai_extracts")}
        wanted = {
            # "scrapingbee" | "s3" | "scrapingbee_fallback" — see process.py
            "fetch_source": "VARCHAR(32) NULL",
        }
        to_add = {c: ddl for c, ddl in wanted.items() if c not in existing}
        if not to_add:
            return
        with engine.begin() as conn:
            for col, ddl in to_add.items():
                conn.execute(text(f"ALTER TABLE page_ai_extracts ADD COLUMN {col} {ddl}"))
                logger.info(f"Added page_ai_extracts.{col}")
    except Exception as e:  # noqa: BLE001
        logger.error(f"Failed to ensure page_ai_extracts columns: {e}", exc_info=True)


def create_app() -> FastAPI:
    app = FastAPI(
        title="ACE-SEM API",
        version="3.4.1",
        docs_url="/sem-api/docs",
        redoc_url="/sem-api/redoc",
        openapi_url="/sem-api/openapi.json",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_allow_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(api_router, prefix="/sem-api")
    app.include_router(admin_scripts_router, prefix="/sem-api")
    app.include_router(migration_router, prefix="/sem-api")
    app.include_router(content_router)
    app.include_router(content_beta_router)
    app.include_router(regression_router)
    app.include_router(vision_router)
    app.include_router(websearch_router)
    app.include_router(workspace_router)
    app.include_router(improve_router)
    app.include_router(inventory_router)
    app.include_router(mentions_router)
    # TEMP COMPAT: expose content routes under /sem-api/content-api/* as well.
    # TODO: Remove this alias once staging/proxy supports direct /content-api/* routing.
    app.include_router(content_router, prefix="/sem-api")
    app.include_router(content_beta_router, prefix="/sem-api")
    app.include_router(regression_router, prefix="/sem-api")
    app.include_router(vision_router, prefix="/sem-api")
    app.include_router(websearch_router, prefix="/sem-api")
    app.include_router(workspace_router, prefix="/sem-api")
    app.include_router(improve_router, prefix="/sem-api")
    app.include_router(inventory_router, prefix="/sem-api")
    app.include_router(mentions_router, prefix="/sem-api")

    # Check and create tables on startup
    @app.on_event("startup")
    async def startup_event():
        logger.info("🚀 Starting up application...")
        check_and_create_tables()
        ensure_content_page_columns()
        ensure_content_beta_columns()
        ensure_page_views_columns()
        ensure_page_ai_extract_columns()

    return app


app = create_app()
