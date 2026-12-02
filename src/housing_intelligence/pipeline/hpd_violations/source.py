"""Official HPD violations sources and ordered source-to-staging mappings."""

DATASET_NAME = "HPD_VIOLATIONS"
SOURCE_DATASET_ID = "wvxf-dwi5"

JSON_API_URL = (
    f"https://data.cityofnewyork.us/resource/{SOURCE_DATASET_ID}.json"
)
CSV_EXPORT_URL = (
    f"https://data.cityofnewyork.us/api/v3/views/{SOURCE_DATASET_ID}"
    "/export.csv?accessType=DOWNLOAD"
)

# CSV header, JSON API field, staging column; order matches the migration.
COLUMN_MAPPINGS: tuple[tuple[str | None, str, str], ...] = (
    ("ViolationID", "violationid", "violation_id"),
    ("BuildingID", "buildingid", "building_id"),
    ("BoroID", "boroid", "borough_code"),
    ("HouseNumber", "housenumber", "house_number"),
    ("StreetName", "streetname", "street_name"),
    ("Postcode", "zip", "zip_code"),
    ("Block", "block", "tax_block"),
    ("Lot", "lot", "tax_lot"),
    ("Class", "class", "violation_class"),
    ("InspectionDate", "inspectiondate", "inspection_date"),
    ("ApprovedDate", "approveddate", "approved_date"),
    ("OriginalCertifyByDate", "originalcertifybydate", "original_certify_by_date"),
    ("OriginalCorrectByDate", "originalcorrectbydate", "original_correct_by_date"),
    ("NewCertifyByDate", "newcertifybydate", "new_certify_by_date"),
    ("NewCorrectByDate", "newcorrectbydate", "new_correct_by_date"),
    ("CertifiedDate", "certifieddate", "certified_date"),
    ("OrderNumber", "ordernumber", "order_number"),
    ("NOVID", "novid", "nov_id"),
    ("NOVDescription", "novdescription", "nov_description"),
    ("NOVIssuedDate", "novissueddate", "nov_issued_date"),
    ("CurrentStatus", "currentstatus", "current_status"),
    ("CurrentStatusDate", "currentstatusdate", "current_status_date"),
    ("ViolationStatus", "violationstatus", "violation_status"),
    ("RentImpairing", "rentimpairing", "rent_impairing"),
    ("BIN", "bin", "bin"),
    ("BBL", "bbl", "bbl"),
    (None, ":updated_at", "source_updated_at"),
)

REQUIRED_CSV_HEADERS = tuple(
    csv_header
    for csv_header, _, _ in COLUMN_MAPPINGS
    if csv_header is not None
)
JSON_API_FIELDS = tuple(api_field for _, api_field, _ in COLUMN_MAPPINGS)
STAGING_COLUMNS = tuple(column for _, _, column in COLUMN_MAPPINGS)
API_SELECT = ",".join(JSON_API_FIELDS)
