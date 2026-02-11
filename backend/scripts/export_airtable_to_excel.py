#!/usr/bin/env python3
"""
Export all Airtable data to Excel file.

This script:
- Fetches all records from Airtable using the AirtableService
- Exports them to an Excel file (.xlsx) with all fields
- Saves to data/exports/airtable_export_YYYYMMDD_HHMMSS.xlsx

Usage (from backend/):
    python scripts/export_airtable_to_excel.py
"""

import sys
from pathlib import Path
from datetime import datetime

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

# Load .env from backend dir
from dotenv import load_dotenv
load_dotenv(backend_dir / ".env")

import pandas as pd
from loguru import logger

from app.core.config import settings
from app.services.airtable import airtable_service


def export_airtable_to_excel(output_dir: Path = None) -> Path:
    """
    Fetch all Airtable records and export to Excel.
    
    Args:
        output_dir: Directory to save Excel file. If None, uses data/exports/
    
    Returns:
        Path to the created Excel file
    """
    if output_dir is None:
        output_dir = backend_dir / "data" / "exports"
    output_dir.mkdir(parents=True, exist_ok=True)

    if airtable_service is None or not settings.airtable_pat:
        raise ValueError(
            "AIRTABLE_PAT is not set. Add it to backend/.env:\n"
            "  AIRTABLE_PAT=patXXX...\n"
            "  AIRTABLE_BASE_ID=...\n"
            "  AIRTABLE_TABLE_ID=...\n"
            "  AIRTABLE_VIEW_ID=..."
        )

    logger.info("📡 Fetching all records from Airtable...")

    try:
        # Fetch all records from Airtable
        records = airtable_service.fetch_all_records()
        logger.info(f"✅ Fetched {len(records)} records from Airtable")
        
        if not records:
            logger.warning("No records found in Airtable")
            return None
        
        # Convert to DataFrame
        df = pd.DataFrame(records)
        
        # Generate filename with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        excel_file = output_dir / f"airtable_export_{timestamp}.xlsx"
        
        logger.info(f"💾 Exporting {len(df)} records to Excel...")
        
        # Check if openpyxl is available
        try:
            import openpyxl
        except ImportError:
            logger.error("❌ openpyxl is required for Excel export. Install it with: pip install openpyxl")
            raise ImportError("openpyxl is required. Install with: pip install openpyxl")
        
        # Export to Excel
        # Use openpyxl engine for .xlsx format
        with pd.ExcelWriter(excel_file, engine='openpyxl') as writer:
            df.to_excel(writer, sheet_name='Airtable Data', index=False)
            
            # Auto-adjust column widths
            worksheet = writer.sheets['Airtable Data']
            from openpyxl.utils import get_column_letter
            for idx, col in enumerate(df.columns, start=1):
                # Get max length of content in column
                max_length = max(
                    df[col].astype(str).map(len).max(),
                    len(str(col))
                )
                # Set column width (with some padding)
                col_letter = get_column_letter(idx)
                worksheet.column_dimensions[col_letter].width = min(max_length + 2, 50)
        
        logger.info(f"✅ Excel file created: {excel_file}")
        logger.info(f"   Total records: {len(df)}")
        logger.info(f"   Columns: {len(df.columns)}")
        logger.info(f"   File size: {excel_file.stat().st_size / 1024:.2f} KB")
        
        # Show column names
        logger.info(f"\n📋 Columns exported:")
        for col in df.columns:
            logger.info(f"   - {col}")
        
        return excel_file
        
    except Exception as e:
        logger.error(f"❌ Error exporting Airtable data: {e}")
        import traceback
        traceback.print_exc()
        raise


def main():
    """Main entry point."""
    print("=" * 80)
    print(" AIRTABLE TO EXCEL EXPORT")
    print("=" * 80)
    print()
    
    try:
        excel_file = export_airtable_to_excel()
        
        if excel_file:
            print()
            print("=" * 80)
            print(" ✅ EXPORT COMPLETE")
            print("=" * 80)
            print(f"\n📄 Excel file saved to:")
            print(f"   {excel_file}")
            print(f"\n💡 You can open this file in Excel or Google Sheets")
        else:
            print("\n⚠️  No data to export")
            
    except Exception as e:
        print(f"\n❌ Export failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()

