#!/usr/bin/env python3
"""
Extract ALL available data from Product Catalog API and export to Excel.

Sheets:
1. Subverticals - canonical list from management verticalsConnection (Insurance, Financial Services, Home, Legal, Health, SMB, Education, Tech & Electronics, Lifestyle, Enterprise)
2. Brands - all brands
3. Rating Types - rating types per subvertical/publisher
4. Products - products for ALL subverticals (up to 10k per subvertical)

Usage (from backend/):
    python scripts/export_prodcat_full.py
    python scripts/export_prodcat_full.py --vertical WeightLoss
    python scripts/export_prodcat_full.py --products-limit 100
    python scripts/export_prodcat_full.py --full  # include affiliate_url, description, rating (1 API call per product)
    python scripts/export_prodcat_full.py --no-products  # brands, subverticals, rating types only

Requires: PROD_CAT in .env
"""
import os
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv
for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break

import argparse
import requests
import pandas as pd
from openpyxl.utils import get_column_letter

PRODCAT_URL_STAGING = "https://product-catalog-api.staging.pcat.mktp-platform.com/graphql"
PRODCAT_URL_PRODUCTION = "https://product-catalog-api.production.pcat.mktp-platform.com/graphql"
PRODCAT_MANAGEMENT_STAGING = "https://product-catalog-api.staging.pcat.mktp-platform.com/management/graphql"
PRODCAT_MANAGEMENT_PRODUCTION = "https://product-catalog-api.production.pcat.mktp-platform.com/management/graphql"

# Canonical subverticals from management API verticalsConnection (Insurance, Financial Services, Home, Legal, Health, SMB, Education, Tech & Electronics, Lifestyle, Enterprise)
SUBVERTICALS_CANONICAL = [
    {"identifier": "TravelInsurance", "name": "Travel Insurance", "vertical": "Insurance"},
    {"identifier": "AutoInsurance", "name": "Auto Insurance", "vertical": "Insurance"},
    {"identifier": "PetInsurance", "name": "Pet Insurance", "vertical": "Insurance"},
    {"identifier": "LifeInsurance", "name": "Life Insurance", "vertical": "Insurance"},
    {"identifier": "RentersInsurance", "name": "Renters Insurance", "vertical": "Insurance"},
    {"identifier": "HealthInsurance", "name": "Health Insurance", "vertical": "Insurance"},
    {"identifier": "HomeInsurance", "name": "Home Insurance", "vertical": "Insurance"},
    {"identifier": "SmallBusinessInsurance", "name": "Small Business Insurance", "vertical": "Insurance"},
    {"identifier": "DisabilityInsurance", "name": "Disability Insurance", "vertical": "Insurance"},
    {"identifier": "JewelleryInsurance", "name": "Jewellery Insurance", "vertical": "Insurance"},
    {"identifier": "LongTermCareInsurance", "name": "Long Term Care Insurance", "vertical": "Insurance"},
    {"identifier": "CommercialAutoInsurance", "name": "Commercial Auto Insurance", "vertical": "Insurance"},
    {"identifier": "PersonalLoan", "name": "Personal Loans", "vertical": "Financial Services"},
    {"identifier": "AutoLoan", "name": "Auto Loans", "vertical": "Financial Services"},
    {"identifier": "Banking", "name": "Banking", "vertical": "Financial Services"},
    {"identifier": "BusinessLoan", "name": "Business Loans", "vertical": "Financial Services"},
    {"identifier": "CreditCard", "name": "Credit cards", "vertical": "Financial Services"},
    {"identifier": "CreditScore", "name": "Credit Score", "vertical": "Financial Services"},
    {"identifier": "DebtRelief", "name": "Debt Relief", "vertical": "Financial Services"},
    {"identifier": "Investing", "name": "Investing", "vertical": "Financial Services"},
    {"identifier": "MoneyTransfer", "name": "Money Transfer", "vertical": "Financial Services"},
    {"identifier": "PersonalFinance", "name": "Personal Finance", "vertical": "Financial Services"},
    {"identifier": "StudentLoan", "name": "Student Loans", "vertical": "Financial Services"},
    {"identifier": "Tax", "name": "Taxes", "vertical": "Financial Services"},
    {"identifier": "Mortgage", "name": "Mortgages", "vertical": "Financial Services"},
    {"identifier": "IdentityTheftProtection", "name": "Identity Theft Protection", "vertical": "Financial Services"},
    {"identifier": "BudgetingApp", "name": "Budgeting Apps", "vertical": "Financial Services"},
    {"identifier": "JunkCar", "name": "Junk Cars", "vertical": "Financial Services"},
    {"identifier": "Moving", "name": "Moving", "vertical": "Home"},
    {"identifier": "HomeWarranty", "name": "Home Warranty", "vertical": "Home"},
    {"identifier": "CarShipping", "name": "Car Shipping", "vertical": "Home"},
    {"identifier": "AutoWarranty", "name": "Auto Warranty", "vertical": "Home"},
    {"identifier": "HomeSecurity", "name": "Home Security", "vertical": "Home"},
    {"identifier": "MobileBroadband", "name": "Mobile & Broadband", "vertical": "Home"},
    {"identifier": "Window", "name": "Windows", "vertical": "Home"},
    {"identifier": "PestControl", "name": "Pest Control", "vertical": "Home"},
    {"identifier": "HomeService", "name": "Home Services", "vertical": "Home"},
    {"identifier": "LawnCare", "name": "Lawn Care", "vertical": "Home"},
    {"identifier": "GutterGuard", "name": "Gutter Guards", "vertical": "Home"},
    {"identifier": "Legal", "name": "Legal", "vertical": "Legal"},
    {"identifier": "Divorce", "name": "Divorce", "vertical": "Legal"},
    {"identifier": "Will", "name": "Wills", "vertical": "Legal"},
    {"identifier": "WeightLoss", "name": "Weight Loss", "vertical": "Health"},
    {"identifier": "HearingAid", "name": "Hearing Aids", "vertical": "Health"},
    {"identifier": "Dating", "name": "Dating", "vertical": "Health"},
    {"identifier": "ErectileDysfunction", "name": "Erectile Dysfunction", "vertical": "Health"},
    {"identifier": "HairLoss", "name": "Hair Loss", "vertical": "Health"},
    {"identifier": "PersonalTrainingCertification", "name": "Personal Training Certifications", "vertical": "Health"},
    {"identifier": "GreenPowder", "name": "Green Powders", "vertical": "Health"},
    {"identifier": "MealDelivery", "name": "Meal Delivery", "vertical": "Health"},
    {"identifier": "MedicalAlertSystem", "name": "Medical Alert Systems", "vertical": "Health"},
    {"identifier": "WalkinTub", "name": "Walk-in Tubs", "vertical": "Health"},
    {"identifier": "OnlineTherapy", "name": "Online Therapy", "vertical": "Health"},
    {"identifier": "SeniorCare", "name": "Senior Care", "vertical": "Health"},
    {"identifier": "AssistedLiving", "name": "Assisted Living", "vertical": "Health"},
    {"identifier": "AcneTreatment", "name": "Acne Treatments", "vertical": "Health"},
    {"identifier": "AnxietyDepressionMed", "name": "Anxiety Depression Meds", "vertical": "Health"},
    {"identifier": "BirthControl", "name": "Birth Control", "vertical": "Health"},
    {"identifier": "Brace", "name": "Braces", "vertical": "Health"},
    {"identifier": "ChildCare", "name": "Child Care", "vertical": "Health"},
    {"identifier": "Prenatal", "name": "Prenatal", "vertical": "Health"},
    {"identifier": "OnlineDietician", "name": "Online Dieticians", "vertical": "Health"},
    {"identifier": "HormoneReplacementTherapy", "name": "Hormone Replacement Therapy", "vertical": "Health"},
    {"identifier": "TestosteroneReplacementTherapy", "name": "Testosterone Replacement Therapy", "vertical": "Health"},
    {"identifier": "OxygenConcentrator", "name": "Oxygen Concentrators", "vertical": "Health"},
    {"identifier": "Collagen", "name": "Collagen", "vertical": "Health"},
    {"identifier": "DnaTesting", "name": "DNA Testing", "vertical": "Health"},
    {"identifier": "Cbd", "name": "CBD", "vertical": "Health"},
    {"identifier": "AntiAging", "name": "Anti Aging", "vertical": "Health"},
    {"identifier": "PetHealth", "name": "Pet Health", "vertical": "Health"},
    {"identifier": "ColdPlunge", "name": "Cold Plunges", "vertical": "Health"},
    {"identifier": "FitnessProgram", "name": "Fitness Programs", "vertical": "Health"},
    {"identifier": "BiomarkerTesting", "name": "Biomarker Testing", "vertical": "Health"},
    {"identifier": "Cpap", "name": "CPAP", "vertical": "Health"},
    {"identifier": "BloodLoss", "name": "Blood Loss", "vertical": "Health"},
    {"identifier": "Botox", "name": "Botox", "vertical": "Health"},
    {"identifier": "Rehab", "name": "Rehab", "vertical": "Health"},
    {"identifier": "PrescriptionGlass", "name": "Prescription Glasses", "vertical": "Health"},
    {"identifier": "NadPlus", "name": "NAD Plus", "vertical": "Health"},
    {"identifier": "HairRemoval", "name": "Hair Removal", "vertical": "Health"},
    {"identifier": "LasikSurgery", "name": "Lasik Surgery", "vertical": "Health"},
    {"identifier": "Medicare", "name": "Medicare", "vertical": "Health"},
    {"identifier": "ProbioticSupplement", "name": "Probiotic Supplements", "vertical": "Health"},
    {"identifier": "WorkoutSupplement", "name": "Workout Supplements", "vertical": "Health"},
    {"identifier": "OtherSupplement", "name": "Other Supplements", "vertical": "Health"},
    {"identifier": "Longevity", "name": "Longevity", "vertical": "Health"},
    {"identifier": "Psychiatry", "name": "Psychiatry", "vertical": "Health"},
    {"identifier": "Skincare", "name": "Skincare", "vertical": "Health"},
    {"identifier": "GroceryDelivery", "name": "Grocery Delivery", "vertical": "Health"},
    {"identifier": "Treadmill", "name": "Treadmills", "vertical": "Health"},
    {"identifier": "Payroll", "name": "Payroll", "vertical": "SMB"},
    {"identifier": "GetYourBusinessOnline", "name": "Get Your Business Online", "vertical": "SMB"},
    {"identifier": "ProjectManagementSoftware", "name": "Project Management Software", "vertical": "SMB"},
    {"identifier": "BusinessPrivacyAndSecurity", "name": "Business Privacy and Security", "vertical": "SMB"},
    {"identifier": "Voip", "name": "VoIP", "vertical": "SMB"},
    {"identifier": "CompanyFormation", "name": "Company Formation", "vertical": "SMB"},
    {"identifier": "Antivirus", "name": "Antivirus", "vertical": "SMB"},
    {"identifier": "Crm", "name": "CRM", "vertical": "SMB"},
    {"identifier": "EmailMarketing", "name": "Email Marketing", "vertical": "SMB"},
    {"identifier": "PosCreditCardProcessing", "name": "POS + Credit Card Processing", "vertical": "SMB"},
    {"identifier": "Seo", "name": "SEO", "vertical": "SMB"},
    {"identifier": "AnsweringService", "name": "Answering Service", "vertical": "SMB"},
    {"identifier": "FleetManagement", "name": "Fleet Management", "vertical": "SMB"},
    {"identifier": "Vpn", "name": "VPN", "vertical": "SMB"},
    {"identifier": "WebsiteBuilder", "name": "Website Builder", "vertical": "SMB"},
    {"identifier": "FinanceAccounting", "name": "Finance & Accounting", "vertical": "SMB"},
    {"identifier": "WebHosting", "name": "Web Hosting", "vertical": "SMB"},
    {"identifier": "ApplicantTrackingSoftware", "name": "Applicant Tracking Software", "vertical": "SMB"},
    {"identifier": "LearningManagementSystem", "name": "Learning Management Systems", "vertical": "SMB"},
    {"identifier": "OnlineBookkeeping", "name": "Online Bookkeeping", "vertical": "SMB"},
    {"identifier": "LanguageLearning", "name": "Language Learning", "vertical": "Education"},
    {"identifier": "ResumeWriting", "name": "Resume Writing", "vertical": "Education"},
    {"identifier": "Bootcamp", "name": "Bootcamp", "vertical": "Education"},
    {"identifier": "ExecEducation", "name": "Exec Education", "vertical": "Education"},
    {"identifier": "CollegeAdmission", "name": "College Admissions", "vertical": "Education"},
    {"identifier": "CybersecurityCourse", "name": "Cybersecurity Courses", "vertical": "Education"},
    {"identifier": "DataAnalysisCourse", "name": "Data Analysis Courses", "vertical": "Education"},
    {"identifier": "ProjectManagementCourse", "name": "Project Management Courses", "vertical": "Education"},
    {"identifier": "Streaming", "name": "Streaming", "vertical": "Tech & Electronics"},
    {"identifier": "MobilePlan", "name": "Mobile Plans", "vertical": "Tech & Electronics"},
    {"identifier": "OnlineGame", "name": "Online Games", "vertical": "Tech & Electronics"},
    {"identifier": "ParentalControl", "name": "Parental Controls", "vertical": "Tech & Electronics"},
    {"identifier": "BackgroundCheck", "name": "Background Checks", "vertical": "Tech & Electronics"},
    {"identifier": "Mattress", "name": "Mattresses", "vertical": "Lifestyle"},
    {"identifier": "BedFrame", "name": "Bed Frames", "vertical": "Lifestyle"},
    {"identifier": "MarketingService", "name": "Marketing Services", "vertical": "Enterprise"},
    {"identifier": "SeniorHomeCare", "name": "Senior Home Care", "vertical": "Enterprise"},
]

PUBLISHERS = [
    "forbes-health",
    "forbes-advisor",
    "forbes-home",
    "forbes-vetted",
    "expertise",
    "dream-advisor",
    "mnet-forbes-advisor",
    "mnet-forbes-health",
]


def _graphql(query: str, variables: dict | None = None, api_key: str | None = None, base_url: str | None = None) -> dict:
    """Execute GraphQL query."""
    key = api_key or os.getenv("PROD_CAT")
    if not key:
        raise ValueError("PROD_CAT not set in .env")
    url = base_url or PRODCAT_URL_STAGING
    headers = {"Content-Type": "application/json", "Authorization": key}
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    resp = requests.post(url, json=payload, headers=headers, timeout=120)
    resp.raise_for_status()
    data = resp.json()
    if "errors" in data:
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data.get("data", {})


def fetch_subverticals(api_key=None, base_url=None) -> list[dict]:
    """Fetch all subverticals from public API (activeSubVerticals)."""
    query = """
    query {
      activeSubVerticals {
        identifier
        name
      }
    }
    """
    return _graphql(query, api_key=api_key, base_url=base_url).get("activeSubVerticals", [])


def fetch_subverticals_from_management(api_key=None, production: bool = False) -> list[dict]:
    """Return canonical subverticals from management verticalsConnection (embedded list)."""
    return SUBVERTICALS_CANONICAL


def fetch_brands(limit: int = 5000, api_key=None, base_url=None) -> list[dict]:
    """Fetch all brands via activeBrandsSearch."""
    query = f"""
    query {{
      activeBrandsSearch(limit: {limit}) {{
        identifier
        name
        internalName
      }}
    }}
    """
    try:
        return _graphql(query, api_key=api_key, base_url=base_url).get("activeBrandsSearch", [])
    except Exception as e:
        print(f"  [Warn] activeBrandsSearch: {e}")
        return []


def fetch_rating_types(sub_vertical: str, publisher: str, api_key=None, base_url=None) -> list[dict]:
    """Fetch rating types for a subvertical/publisher."""
    query = f'''
    query {{
      activeRatingTypes(subVerticalIdentifier: "{sub_vertical}", publisherIdentifier: "{publisher}") {{
        identifier
        name
      }}
    }}
    '''
    try:
        data = _graphql(query, api_key=api_key, base_url=base_url)
        rows = data.get("activeRatingTypes", [])
        for r in rows:
            r["_subVertical"] = sub_vertical
            r["_publisher"] = publisher
        return rows
    except Exception:
        return []


def fetch_products(
    sub_vertical: str | None = None,
    publisher: str | None = None,
    limit: int = 10000,
    api_key=None,
    base_url=None,
) -> list[dict]:
    """Fetch products via activeProductsSearch. API does not support offset; use high limit for all products."""
    args = [f"limit: {limit}"]
    if publisher:
        args.append(f'publisherIdentifier: "{publisher}"')
    if sub_vertical:
        args.append(f'subVerticalIdentifier: "{sub_vertical}"')
    args_str = ", ".join(args)
    query = f"""
    query {{
      activeProductsSearch({args_str}) {{
        productIdentifier
        name
        internalName
        subVerticalIdentifier
        brandIdentifier
        promotions {{
          promotionIdentifier
          promotionName
          publisherIdentifier
        }}
      }}
    }}
    """
    data = _graphql(query, api_key=api_key, base_url=base_url)
    return data.get("activeProductsSearch", [])


def fetch_all_products(
    sub_vertical: str | None = None,
    publisher: str | None = None,
    limit: int = 10000,
    api_key=None,
    base_url=None,
) -> list[dict]:
    """Fetch all products from a vertical (or all verticals). API has no offset; uses high limit."""
    return fetch_products(
        sub_vertical=sub_vertical,
        publisher=publisher,
        limit=limit,
        api_key=api_key,
        base_url=base_url,
    )


def flatten_promotions(promos: list) -> str:
    """Flatten promotions list to string for Excel."""
    if not promos:
        return ""
    return " | ".join(f"{p.get('promotionName', '')} ({p.get('publisherIdentifier', '')})" for p in promos)


def _subvertical_to_query_name(identifier: str) -> str:
    """Map subVerticalIdentifier to product query name. E.g. WeightLoss -> activeWeightLossProduct."""
    if not identifier:
        return ""
    return f"active{identifier}Product"


def fetch_product_full(
    product_identifier: str,
    sub_vertical: str,
    publisher: str | None,
    api_key=None,
    base_url=None,
) -> dict | None:
    """Fetch full product details via product-type-specific query (urls, rating, extraDetailsField, etc.)."""
    query_name = _subvertical_to_query_name(sub_vertical)
    if not query_name:
        return None
    args = [f'productIdentifier: "{product_identifier}"']
    if publisher:
        args.append(f'publisherIdentifier: "{publisher}"')
    args.append("semAvailable: null")
    args_str = ", ".join(args)
    query = f"""
    query ProductFull {{
      {query_name}({args_str}) {{
        productIdentifier
        displayTitle
        brandName
        internalBrandName
        brandIdentifier
        verticalName
        subVerticalName
        productSubTypeName
        urls {{ url urlType affiliate publisherIdentifier }}
        defaultRating {{ numericalValue textValue rangeMax }}
        extraDetailsField {{ value label }}
        lastUpdatedDate
      }}
    }}
    """
    try:
        data = _graphql(query, api_key=api_key, base_url=base_url)
        return data.get(query_name)
    except Exception:
        return None


def main():
    parser = argparse.ArgumentParser(description="Export full Product Catalog API data to Excel")
    parser.add_argument("--vertical", help="Limit products to this subvertical (e.g. WeightLoss)")
    parser.add_argument("--publisher", help="Limit to publisher (e.g. forbes-health)")
    parser.add_argument("--products-limit", type=int, default=None, help="Max products per vertical (default: all). Use to cap for testing.")
    parser.add_argument("--brands-limit", type=int, default=5000, help="Max brands (default 5000)")
    parser.add_argument("--no-products", action="store_true", help="Skip products sheet (brands, subverticals, rating types only)")
    parser.add_argument("--full", action="store_true", help="Fetch full details per product (affiliate_url, description, rating). Slower: 1 API call per product.")
    parser.add_argument("--production", action="store_true", help="Use production API")
    parser.add_argument("--no-use-management", dest="use_management", action="store_false", help="Use activeSubVerticals instead of management verticalsConnection (default: use management)")
    parser.set_defaults(use_management=True)
    parser.add_argument("--out", help="Output Excel path")
    args = parser.parse_args()

    api_key = os.getenv("PROD_CAT")
    if not api_key:
        print("[X] PROD_CAT not set in .env")
        sys.exit(1)

    base_url = PRODCAT_URL_PRODUCTION if args.production else PRODCAT_URL_STAGING
    print(f"Using API: {base_url}")
    print(f"Subverticals: {'canonical (management)' if args.use_management else 'activeSubVerticals'}\n")

    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.out) if args.out else out_dir / "prodcat_full_export.xlsx"

    sheets = {}

    # 1. Subverticals
    print("Fetching subverticals...")
    if args.use_management:
        subs = fetch_subverticals_from_management(api_key=api_key, production=args.production)
        subs_df = pd.DataFrame(subs)
        if "vertical" in subs_df.columns:
            subs_df = subs_df[["identifier", "name", "vertical"]]
        else:
            subs_df = subs_df[["identifier", "name"]]
        sheets["Subverticals"] = subs_df
    else:
        subs = fetch_subverticals(api_key=api_key, base_url=base_url)
        sheets["Subverticals"] = pd.DataFrame(subs)
    print(f"  {len(subs)} subverticals")

    # 2. Brands
    print("Fetching brands...")
    brands = fetch_brands(limit=args.brands_limit, api_key=api_key, base_url=base_url)
    sheets["Brands"] = pd.DataFrame(brands)
    print(f"  {len(brands)} brands")

    # 3. Rating types (sample: forbes-health + a few subverticals)
    print("Fetching rating types...")
    rating_rows = []
    sample_subs = ["WeightLoss", "CreditCard", "Dating", "OnlineTherapy"] if not args.vertical else [args.vertical]
    for sv in sample_subs:
        for pub in ["forbes-health", "forbes-advisor"]:
            rows = fetch_rating_types(sv, pub, api_key=api_key, base_url=base_url)
            rating_rows.extend(rows)
    if rating_rows:
        sheets["RatingTypes"] = pd.DataFrame(rating_rows)
        print(f"  {len(rating_rows)} rating type entries")
    else:
        print("  (none or API not available)")

    # 4. Products
    if not args.no_products:
        print("Fetching products (all subverticals)...")
        all_products = []
        subverticals = [args.vertical] if args.vertical else [s.get("identifier") for s in subs if s.get("identifier")]
        total_prods = 0
        for sv_idx, sv in enumerate(subverticals):
            if not sv:
                continue
            if args.products_limit:
                prods = fetch_products(
                    sub_vertical=sv,
                    publisher=args.publisher,
                    limit=args.products_limit,
                    api_key=api_key,
                    base_url=base_url,
                )
            else:
                prods = fetch_all_products(
                    sub_vertical=sv,
                    publisher=args.publisher,
                    limit=10000,
                    api_key=api_key,
                    base_url=base_url,
                )
            for i, p in enumerate(prods):
                row = {
                    "productIdentifier": p.get("productIdentifier", ""),
                    "name": p.get("name", ""),
                    "internalName": p.get("internalName", ""),
                    "subVerticalIdentifier": p.get("subVerticalIdentifier", ""),
                    "brandIdentifier": p.get("brandIdentifier", ""),
                    "promotions_summary": flatten_promotions(p.get("promotions") or []),
                }
                if args.full:
                    full = fetch_product_full(
                        p.get("productIdentifier", ""),
                        sv,
                        args.publisher,
                        api_key=api_key,
                        base_url=base_url,
                    )
                    if full:
                        row["displayTitle"] = full.get("displayTitle", "")
                        row["brandName"] = full.get("brandName", "")
                        row["verticalName"] = full.get("verticalName", "")
                        row["subVerticalName"] = full.get("subVerticalName", "")
                        row["productSubTypeName"] = full.get("productSubTypeName", "")
                        row["lastUpdatedDate"] = full.get("lastUpdatedDate", "")
                        dr = full.get("defaultRating") or {}
                        row["rating_value"] = dr.get("numericalValue")
                        row["rating_text"] = dr.get("textValue", "")
                        row["rating_rangeMax"] = dr.get("rangeMax")
                        urls = full.get("urls") or []
                        sem_urls = [u for u in urls if (u.get("urlType") or "").upper().find("SEM") >= 0]
                        row["affiliate_url"] = (sem_urls[0].get("url") if sem_urls else (urls[0].get("url") if urls else "")) or ""
                        extra = full.get("extraDetailsField") or []
                        parts = []
                        for e in extra:
                            if isinstance(e, dict) and e.get("value"):
                                parts.append(f"{e.get('label', '')}: {e.get('value', '')}")
                        row["description"] = " | ".join(parts)
                    else:
                        row["displayTitle"] = row["brandName"] = row["verticalName"] = row["subVerticalName"] = ""
                        row["productSubTypeName"] = row["lastUpdatedDate"] = row["affiliate_url"] = row["description"] = ""
                all_products.append(row)
                total_prods += 1
                if args.full and (total_prods % 50 == 0):
                    print(f"  Fetched full details: {total_prods} products...")
            print(f"  {sv}: {len(prods)} products")
        if all_products:
            sheets["Products"] = pd.DataFrame(all_products)
            print(f"  Total: {len(all_products)} products")

    if not sheets:
        print("No data to export.")
        sys.exit(1)

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        for sheet_name, df in sheets.items():
            df.to_excel(writer, sheet_name=sheet_name, index=False)
            ws = writer.sheets[sheet_name]
            for idx, col in enumerate(df.columns, start=1):
                max_len = max(df[col].astype(str).map(len).max(), len(str(col)))
                ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 55)

    print(f"\nExcel saved: {out_path}")
    for name, df in sheets.items():
        print(f"  Sheet '{name}': {len(df)} rows")


if __name__ == "__main__":
    main()
