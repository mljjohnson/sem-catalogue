from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import logging
from sqlalchemy import inspect, text

from app.core.config import settings
from app.api.routes import router as api_router
from app.api.routes_content import router as content_router
from app.api.routes_content_beta import router as content_beta_router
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
            AdminUser,
            ContentPage,
            ContentPageExtract,
            ContentListing,
            ContentBetaRun,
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
            "daily_tasks_control",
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


def create_app() -> FastAPI:
    app = FastAPI(
        title="ACE-SEM API",
        version="3.2.0",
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
    app.include_router(content_router)
    app.include_router(content_beta_router)
    # TEMP COMPAT: expose content routes under /sem-api/content-api/* as well.
    # TODO: Remove this alias once staging/proxy supports direct /content-api/* routing.
    app.include_router(content_router, prefix="/sem-api")
    app.include_router(content_beta_router, prefix="/sem-api")
    
    # Check and create tables on startup
    @app.on_event("startup")
    async def startup_event():
        logger.info("🚀 Starting up application...")
        check_and_create_tables()
    
    return app


app = create_app()





