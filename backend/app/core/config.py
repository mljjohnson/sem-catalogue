from typing import List, Optional

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from app.core.environment import env


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")
    env: Optional[str] = Field(default=None, validation_alias="ENV")

    # MySQL specific envs
    mysql_host: Optional[str] = Field(default=None, validation_alias="MYSQL_HOST")
    mysql_port: Optional[int] = Field(default=None, validation_alias="MYSQL_PORT")
    mysql_user: Optional[str] = Field(default=None, validation_alias="MYSQL_USER")
    mysql_password: Optional[str] = Field(default=None, validation_alias="MYSQL_PASSWORD")
    mysql_database: Optional[str] = Field(default=None, validation_alias="MYSQL_DATABASE")

    # Direct URL fallback (removed - use MYSQL_* or DB_* vars instead)
    database_url: Optional[str] = Field(
        default=None,
        validation_alias="DATABASE_URL",
    )
    scrapingbee_api_key: Optional[str] = Field(
        default=None, validation_alias="SCRAPINGBEE_API_KEY"
    )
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

    # Product Catalog API (GraphQL - product data, ratings, affiliate URLs)
    prod_cat_api_key: Optional[str] = Field(default=None, validation_alias="PROD_CAT")

    # Optional: server-to-server admin actions (e.g. curl to staging) without browser OIDC
    admin_api_token: Optional[str] = Field(default=None, validation_alias="ADMIN_API_TOKEN")
    
    # Google Cloud / BigQuery integration
    google_application_credentials: Optional[str] = Field(default=None, validation_alias="GOOGLE_APPLICATION_CREDENTIALS")
    google_cloud_project: Optional[str] = Field(default=None, validation_alias="GOOGLE_CLOUD_PROJECT")
    
    # AWS S3 integration
    aws_region: Optional[str] = Field(default="us-east-1", validation_alias="AWS_REGION")
    aws_s3_endpoint_url: Optional[str] = Field(default=None, validation_alias="AWS_S3_ENDPOINT_URL")
    aws_access_key_id: Optional[str] = Field(default=None, validation_alias="AWS_ACCESS_KEY_ID")
    aws_secret_access_key: Optional[str] = Field(default=None, validation_alias="AWS_SECRET_ACCESS_KEY")
    aws_session_token: Optional[str] = Field(default=None, validation_alias="AWS_SESSION_TOKEN")
    s3_archive_bucket: Optional[str] = Field(default="prod-fa-crawler", validation_alias="S3_ARCHIVE_BUCKET")


settings = Settings()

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
    # No database configuration found - this will cause an error when trying to connect
    raise ValueError("No database configuration found. Please set MYSQL_* environment variables or provide DATABASE_URL")

# Normalize CORS origins: drop trailing slashes and whitespace
settings.cors_allow_origins = [o.rstrip("/") for o in settings.cors_allow_origins]



