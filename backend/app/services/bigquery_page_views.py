"""
BigQuery API script to run page views query across Forbes properties.
Optimized for daily automated execution with service account authentication.

Sessions sync (default): Silver `ga_base.page_views` — `event_date` rolling window + `COUNT(DISTINCT session_id)`.
Override with env `BQ_SESSIONS_SOURCE=gold` to use legacy Gold unions + `partition_date`.

Env:
  BQ_SESSIONS_SOURCE=silver|gold   (default silver)
  SILVER_PAGE_VIEWS_TABLE          (default fm-silver-layer.ga_base.page_views)
  BQ_SESSIONS_WINDOW_DAYS          (default 30)
  BQ_SESSIONS_LISTICLE_PATH_ONLY   (default true — `visit_page` path contains /l/, matches old Gold filter)
  SILVER_BQ_QUERY_PROJECT          (optional; default fm-silver-layer for query jobs)
"""

import json
import os
from google.cloud import bigquery
from google.oauth2 import service_account
import pandas as pd
from typing import Optional
import logging
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Set up logging with timestamp for automated runs
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(f'bigquery_run_{datetime.now().strftime("%Y%m%d")}.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# SQL fragments (strip ?/# from visit_page in BigQuery)
_BQ_STRIP_Q = r"(\?|#).*"
_BQ_EMPTY = "''"


def bq_sessions_use_gold_source() -> bool:
    """Legacy Gold unions + partition_date."""
    return os.getenv("BQ_SESSIONS_SOURCE", "silver").lower() in ("gold", "legacy")


def sessions_bigquery_project_id() -> str:
    """Project used to run BigQuery jobs for session sync (must match table access for the service account)."""
    if bq_sessions_use_gold_source():
        return os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT") or "fm-gold-layer"
    return os.getenv("SILVER_BQ_QUERY_PROJECT") or "fm-silver-layer"


def sessions_sync_service_account_email() -> Optional[str]:
    """Return service account client_email from GOOGLE_APPLICATION_CREDENTIALS (file path or inline JSON)."""
    creds_val = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not creds_val:
        return None
    if isinstance(creds_val, str) and creds_val.strip().startswith("{"):
        try:
            info = json.loads(creds_val)
            return info.get("client_email")
        except Exception:
            return None
    path = creds_val
    if path and not os.path.isabs(path):
        base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
        path = os.path.join(base_dir, path)
    if path and os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                info = json.load(f)
            return info.get("client_email")
        except Exception:
            return None
    return None


class BigQueryPageViews:
    def __init__(self, project_id: Optional[str] = None, credentials_path: Optional[str] = None):
        """
        Initialize BigQuery client with service account authentication.
        
        Args:
            project_id: GCP project ID. If None, will use from environment or credentials.
            credentials_path: Path to service account JSON file. If None, will use environment variable.
        """
        try:
            # Get credentials from parameter, environment, or default
            creds_val = credentials_path or os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
            gcp_project = project_id or os.getenv('GOOGLE_CLOUD_PROJECT')

            credentials = None
            if creds_val:
                # Case 1: JSON string stored in env/.env
                if isinstance(creds_val, str) and creds_val.strip().startswith('{'):
                    try:
                        import json as _json
                        info = _json.loads(creds_val)
                        credentials = service_account.Credentials.from_service_account_info(info)
                        gcp_project = gcp_project or info.get('project_id')
                        logger.info("BigQuery credentials loaded from JSON in environment")
                    except Exception as e:
                        logger.warning(f"Failed to parse GOOGLE_APPLICATION_CREDENTIALS as JSON: {e}")
                        credentials = None
                # Case 2: path to JSON file (relative or absolute)
                if credentials is None:
                    # Resolve relative path if needed
                    path = creds_val
                    if path and not os.path.isabs(path):
                        # Resolve relative to backend directory (this file is under backend/app/services)
                        base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
                        path = os.path.join(base_dir, path)
                    if path and os.path.exists(path):
                        credentials = service_account.Credentials.from_service_account_file(path)
                        if not gcp_project:
                            gcp_project = credentials.project_id
                        logger.info("BigQuery credentials loaded from file path")

                # Inline JSON in env failed to parse but still starts with '{': do not fall through to
                # default credentials — google.auth would treat the raw string as a file path ("File { was not found").
                if credentials is None and isinstance(creds_val, str) and creds_val.strip().startswith("{"):
                    raise ValueError(
                        "GOOGLE_APPLICATION_CREDENTIALS looks like JSON but is not valid JSON, or is split across "
                        "lines (python-dotenv cannot load multiline values). Use a single-line JSON string, or set "
                        "GOOGLE_APPLICATION_CREDENTIALS to the absolute path of your service account .json file."
                    )

            if credentials is not None:
                self.client = bigquery.Client(credentials=credentials, project=gcp_project)
                logger.info(f"BigQuery client initialized with service account for project: {self.client.project}")
            else:
                # Fall back to default ADC (useful in local dev with gcloud auth application-default login)
                self.client = bigquery.Client(project=gcp_project)
                logger.info(f"BigQuery client initialized with default credentials for project: {self.client.project}")
                logger.warning("Using default credentials - set GOOGLE_APPLICATION_CREDENTIALS for service account auth")
            
        except Exception as e:
            logger.error(f"Failed to initialize BigQuery client: {e}")
            logger.error("Make sure GOOGLE_APPLICATION_CREDENTIALS points to a valid service account JSON file")
            raise

    def get_silver_page_views_query(self) -> str:
        """
        Silver unified table: distinct sessions per (property, path) over rolling event_date window.
        Aligns with product: active pages use sessions in the last N days (default 30).
        """
        table = os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views").strip().strip("`")
        days = max(1, int(os.getenv("BQ_SESSIONS_WINDOW_DAYS", "30")))
        listicle_only = os.getenv("BQ_SESSIONS_LISTICLE_PATH_ONLY", "true").lower() in ("1", "true", "yes")
        listicle_sql = "AND visit_page LIKE '%/l/%'" if listicle_only else ""
        pat = _BQ_STRIP_Q
        emp = _BQ_EMPTY
        return f"""
        WITH cleaned AS (
          SELECT
            property,
            session_id,
            LOWER(RTRIM(
              IF(
                REGEXP_CONTAINS(REGEXP_REPLACE(visit_page, r'{pat}', {emp}), r'^https?://'),
                REGEXP_REPLACE(REGEXP_REPLACE(visit_page, r'{pat}', {emp}), r'^https?://[^/]+', {emp}),
                REGEXP_REPLACE(visit_page, r'{pat}', {emp})
              ),
              '/'
            )) AS visit_page
          FROM `{table}`
          WHERE event_date > DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)
        ),
        _agg AS (
          SELECT
            property,
            visit_page,
            COUNT(DISTINCT session_id) AS sessions
          FROM cleaned
          WHERE TRUE {listicle_sql}
          GROUP BY property, visit_page
        )
        SELECT
          *,
          CASE WHEN sessions > 0 THEN "Live" ELSE "Dead" END AS live
        FROM _agg
        ORDER BY sessions ASC
        """

    def get_gold_page_views_query(self) -> str:
        """
        Legacy: Gold reporting tables + partition_date (last ~30 days) + /l/ filter.
        """
        return """
        WITH _page_views AS (
        SELECT
          'advisor' AS property,
          RTRIM(
            CASE 
              WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
              ELSE visit_page
            END,
            '/'
          ) AS visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_advisor_reporting.00_reports_fm_adv_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          ALL
        UNION ALL
        SELECT
          'home' AS property,
          RTRIM(
            CASE 
              WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
              ELSE visit_page
            END,
            '/'
          ) AS visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_home_reporting.00_reports_fm_hom_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          ALL
        UNION ALL
        SELECT
          'health' AS property,
          RTRIM(
            CASE 
              WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
              ELSE visit_page
            END,
            '/'
          ) AS visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          ALL
        UNION ALL
        SELECT
          'betting' AS property,
          RTRIM(
            CASE 
              WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
              ELSE visit_page
            END,
            '/'
          ) AS visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_betting_reporting.00_reports_fm_bet_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          ALL
        UNION ALL
        SELECT
          'dollargeek' AS property,
          RTRIM(
            CASE 
              WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
              ELSE visit_page
            END,
            '/'
          ) AS visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_dollargeek_tracking.fm_dol_ga_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          ALL
        UNION ALL
        SELECT
          'expertise' AS property,
          RTRIM(
            CASE 
              WHEN STRPOS(visit_page, '?') > 0 THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)
              ELSE visit_page
            END,
            '/'
          ) AS visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_expertise_tracking.fm_exp_ga_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          ALL
        )
        SELECT 
          *, 
          CASE 
            WHEN _page_views.sessions > 0 THEN "Live" 
            ELSE "Dead" 
          END AS live 
        FROM _page_views 
        ORDER BY sessions ASC
        """

    def get_page_views_query(self) -> str:
        """Default: Silver event_date window; set BQ_SESSIONS_SOURCE=gold for legacy Gold query."""
        if bq_sessions_use_gold_source():
            logger.info("Page views query: Gold (partition_date, legacy)")
            return self.get_gold_page_views_query()
        logger.info("Page views query: Silver ga_base.page_views (event_date, default)")
        return self.get_silver_page_views_query()

    def run_query(self, query: str) -> pd.DataFrame:
        """
        Execute BigQuery SQL and return results as pandas DataFrame.
        
        Args:
            query: SQL query string
            
        Returns:
            pandas DataFrame with query results
        """
        try:
            logger.info("Executing BigQuery...")
            
            # Configure query job
            job_config = bigquery.QueryJobConfig()
            job_config.use_legacy_sql = False
            
            # Run query
            query_job = self.client.query(query, job_config=job_config)
            
            logger.info(f"Query job started: {query_job.job_id}")
            
            # Wait for results
            results = query_job.result()
            
            # Convert to DataFrame
            df = results.to_dataframe()
            
            logger.info(f"Query completed successfully. Rows returned: {len(df)}")
            
            return df
            
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            raise

    def run_page_views_analysis(self) -> pd.DataFrame:
        """
        Run the page views analysis and return results.
        
        Returns:
            pandas DataFrame with page views analysis
        """
        query = self.get_page_views_query()
        return self.run_query(query)

    def save_results(self, df: pd.DataFrame, filename: Optional[str] = None):
        """
        Save results to CSV file with timestamp for automated runs.
        
        Args:
            df: DataFrame to save
            filename: Output filename. If None, will use timestamped filename.
        """
        try:
            if filename is None:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                filename = f"page_views_results_{timestamp}.csv"
            
            df.to_csv(filename, index=False)
            logger.info(f"Results saved to {filename}")
            
            # Also save a "latest" version for easy access
            latest_filename = "page_views_results_latest.csv"
            df.to_csv(latest_filename, index=False)
            logger.info(f"Latest results saved to {latest_filename}")
            
        except Exception as e:
            logger.error(f"Failed to save results: {e}")
            raise

def main():
    """
    Main execution function.
    """
    try:
        # Initialize BigQuery client — project must match session source (Silver vs Gold)
        bq = BigQueryPageViews(
            project_id=sessions_bigquery_project_id(),
            credentials_path=os.getenv("GOOGLE_APPLICATION_CREDENTIALS"),
        )
        
        # Run page views analysis
        logger.info("Starting page views analysis...")
        results_df = bq.run_page_views_analysis()
        
        # Display summary
        print(f"\n=== Page Views Analysis Results ===")
        print(f"Total rows: {len(results_df)}")
        print(f"Properties analyzed: {results_df['property'].unique()}")
        print(f"Live pages: {len(results_df[results_df['live'] == 'Live'])}")
        print(f"eWaste pages: {len(results_df[results_df['live'] == 'eWaste'])}")
        
        # Show top 10 pages by sessions
        print(f"\n=== Top 10 Pages by Sessions ===")
        top_pages = results_df.nlargest(10, 'sessions')
        print(top_pages[['property', 'visit_page', 'sessions', 'live']].to_string(index=False))
        
        # Save results
        bq.save_results(results_df)
        
        print(f"\nFull results saved to page_views_results.csv")
        
    except Exception as e:
        logger.error(f"Script execution failed: {e}")
        return 1
    
    return 0

if __name__ == "__main__":
    exit(main())