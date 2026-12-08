-- Shared inline CTEs: validation and MERGE use identical rules.
-- NOT MATERIALIZED avoids spooling a full normalized copy of the historical data.
raw AS NOT MATERIALIZED (
    SELECT nullif(btrim(violation_id), '') AS raw_violation_id,
        nullif(btrim(building_id), '') AS raw_building_id,
        nullif(btrim(borough_code), '') AS raw_borough_code,
        nullif(btrim(house_number), '') AS raw_house_number,
        nullif(btrim(street_name), '') AS raw_street_name,
        nullif(btrim(zip_code), '') AS raw_zip_code,
        nullif(btrim(tax_block), '') AS raw_tax_block,
        nullif(btrim(tax_lot), '') AS raw_tax_lot,
        nullif(btrim(violation_class), '') AS raw_violation_class,
        nullif(btrim(inspection_date), '') AS raw_inspection_date,
        nullif(btrim(approved_date), '') AS raw_approved_date,
        nullif(btrim(original_certify_by_date), '') AS raw_original_certify_by_date,
        nullif(btrim(original_correct_by_date), '') AS raw_original_correct_by_date,
        nullif(btrim(new_certify_by_date), '') AS raw_new_certify_by_date,
        nullif(btrim(new_correct_by_date), '') AS raw_new_correct_by_date,
        nullif(btrim(certified_date), '') AS raw_certified_date,
        nullif(btrim(order_number), '') AS raw_order_number,
        nullif(btrim(nov_id), '') AS raw_nov_id,
        nullif(btrim(nov_description), '') AS raw_nov_description,
        nullif(btrim(nov_issued_date), '') AS raw_nov_issued_date,
        nullif(btrim(current_status), '') AS raw_current_status,
        nullif(btrim(current_status_date), '') AS raw_current_status_date,
        nullif(btrim(violation_status), '') AS raw_violation_status,
        nullif(btrim(rent_impairing), '') AS raw_rent_impairing,
        nullif(btrim(bin), '') AS raw_bin,
        nullif(btrim(bbl), '') AS raw_bbl,
        nullif(btrim(source_updated_at), '') AS raw_source_updated_at
    FROM staging.hpd_violations
),
iso_dates AS NOT MATERIALIZED (
    SELECT raw.*,
        CASE WHEN raw_inspection_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_inspection_date, 7, 4) || '-' || substring(raw_inspection_date, 1, 2) || '-' || substring(raw_inspection_date, 4, 2)
             WHEN raw_inspection_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_inspection_date
             WHEN raw_inspection_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_inspection_date, 'timestamp') THEN left(raw_inspection_date, 10)
        END AS iso_inspection_date,
        CASE WHEN raw_approved_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_approved_date, 7, 4) || '-' || substring(raw_approved_date, 1, 2) || '-' || substring(raw_approved_date, 4, 2)
             WHEN raw_approved_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_approved_date
             WHEN raw_approved_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_approved_date, 'timestamp') THEN left(raw_approved_date, 10)
        END AS iso_approved_date,
        CASE WHEN raw_original_certify_by_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_original_certify_by_date, 7, 4) || '-' || substring(raw_original_certify_by_date, 1, 2) || '-' || substring(raw_original_certify_by_date, 4, 2)
             WHEN raw_original_certify_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_original_certify_by_date
             WHEN raw_original_certify_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_original_certify_by_date, 'timestamp') THEN left(raw_original_certify_by_date, 10)
        END AS iso_original_certify_by_date,
        CASE WHEN raw_original_correct_by_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_original_correct_by_date, 7, 4) || '-' || substring(raw_original_correct_by_date, 1, 2) || '-' || substring(raw_original_correct_by_date, 4, 2)
             WHEN raw_original_correct_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_original_correct_by_date
             WHEN raw_original_correct_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_original_correct_by_date, 'timestamp') THEN left(raw_original_correct_by_date, 10)
        END AS iso_original_correct_by_date,
        CASE WHEN raw_new_certify_by_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_new_certify_by_date, 7, 4) || '-' || substring(raw_new_certify_by_date, 1, 2) || '-' || substring(raw_new_certify_by_date, 4, 2)
             WHEN raw_new_certify_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_new_certify_by_date
             WHEN raw_new_certify_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_new_certify_by_date, 'timestamp') THEN left(raw_new_certify_by_date, 10)
        END AS iso_new_certify_by_date,
        CASE WHEN raw_new_correct_by_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_new_correct_by_date, 7, 4) || '-' || substring(raw_new_correct_by_date, 1, 2) || '-' || substring(raw_new_correct_by_date, 4, 2)
             WHEN raw_new_correct_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_new_correct_by_date
             WHEN raw_new_correct_by_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_new_correct_by_date, 'timestamp') THEN left(raw_new_correct_by_date, 10)
        END AS iso_new_correct_by_date,
        CASE WHEN raw_certified_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_certified_date, 7, 4) || '-' || substring(raw_certified_date, 1, 2) || '-' || substring(raw_certified_date, 4, 2)
             WHEN raw_certified_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_certified_date
             WHEN raw_certified_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_certified_date, 'timestamp') THEN left(raw_certified_date, 10)
        END AS iso_certified_date,
        CASE WHEN raw_nov_issued_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_nov_issued_date, 7, 4) || '-' || substring(raw_nov_issued_date, 1, 2) || '-' || substring(raw_nov_issued_date, 4, 2)
             WHEN raw_nov_issued_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_nov_issued_date
             WHEN raw_nov_issued_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_nov_issued_date, 'timestamp') THEN left(raw_nov_issued_date, 10)
        END AS iso_nov_issued_date,
        CASE WHEN raw_current_status_date ~ '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
             THEN substring(raw_current_status_date, 7, 4) || '-' || substring(raw_current_status_date, 1, 2) || '-' || substring(raw_current_status_date, 4, 2)
             WHEN raw_current_status_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN raw_current_status_date
             WHEN raw_current_status_date ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})?$'
                  AND pg_input_is_valid(raw_current_status_date, 'timestamp') THEN left(raw_current_status_date, 10)
        END AS iso_current_status_date
    FROM raw
),
parsed AS NOT MATERIALIZED (
    SELECT iso_dates.*,
        CASE WHEN raw_violation_id ~ '^[0-9]+$' AND pg_input_is_valid(raw_violation_id, 'bigint')
             THEN raw_violation_id::bigint END AS parsed_violation_id,
        CASE WHEN raw_building_id ~ '^[0-9]+$' AND pg_input_is_valid(raw_building_id, 'bigint')
             THEN raw_building_id::bigint END AS parsed_building_id,
        CASE WHEN raw_nov_id ~ '^[0-9]+$' AND pg_input_is_valid(raw_nov_id, 'bigint')
             THEN raw_nov_id::bigint END AS parsed_nov_id,
        CASE WHEN raw_borough_code ~ '^[0-9]+$' AND pg_input_is_valid(raw_borough_code, 'smallint')
             THEN raw_borough_code::smallint END AS parsed_borough_code,
        CASE WHEN raw_tax_block ~ '^[0-9]+$' AND pg_input_is_valid(raw_tax_block, 'integer')
             THEN raw_tax_block::integer END AS parsed_tax_block,
        CASE WHEN raw_tax_lot ~ '^[0-9]+$' AND pg_input_is_valid(raw_tax_lot, 'integer')
             THEN raw_tax_lot::integer END AS parsed_tax_lot
    FROM iso_dates
),
attributes AS NOT MATERIALIZED (
    SELECT parsed.*,
        CASE WHEN parsed_violation_id BETWEEN 1 AND 9223372036854775807 THEN parsed_violation_id END AS violation_id,
        CASE WHEN parsed_building_id BETWEEN 1 AND 9223372036854775807 THEN parsed_building_id END AS building_id,
        CASE WHEN parsed_borough_code BETWEEN 1 AND 5 THEN parsed_borough_code END AS borough_code,
        raw_house_number AS house_number,
        raw_street_name AS street_name,
        raw_zip_code AS zip_code,
        CASE WHEN parsed_tax_block BETWEEN 1 AND 99999 THEN parsed_tax_block END AS tax_block,
        CASE WHEN parsed_tax_lot BETWEEN 1 AND 9999 THEN parsed_tax_lot END AS tax_lot,
        raw_violation_class AS violation_class,
        CASE WHEN pg_input_is_valid(iso_inspection_date, 'date') THEN
             CASE WHEN iso_inspection_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_inspection_date::date END END AS inspection_date,
        CASE WHEN pg_input_is_valid(iso_approved_date, 'date') THEN
             CASE WHEN iso_approved_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_approved_date::date END END AS approved_date,
        CASE WHEN pg_input_is_valid(iso_original_certify_by_date, 'date') THEN
             CASE WHEN iso_original_certify_by_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_original_certify_by_date::date END END AS original_certify_by_date,
        CASE WHEN pg_input_is_valid(iso_original_correct_by_date, 'date') THEN
             CASE WHEN iso_original_correct_by_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_original_correct_by_date::date END END AS original_correct_by_date,
        CASE WHEN pg_input_is_valid(iso_new_certify_by_date, 'date') THEN
             CASE WHEN iso_new_certify_by_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_new_certify_by_date::date END END AS new_certify_by_date,
        CASE WHEN pg_input_is_valid(iso_new_correct_by_date, 'date') THEN
             CASE WHEN iso_new_correct_by_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_new_correct_by_date::date END END AS new_correct_by_date,
        CASE WHEN pg_input_is_valid(iso_certified_date, 'date') THEN
             CASE WHEN iso_certified_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_certified_date::date END END AS certified_date,
        raw_order_number AS order_number,
        CASE WHEN parsed_nov_id BETWEEN 1 AND 9223372036854775807 THEN parsed_nov_id END AS nov_id,
        raw_nov_description AS nov_description,
        CASE WHEN pg_input_is_valid(iso_nov_issued_date, 'date') THEN
             CASE WHEN iso_nov_issued_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_nov_issued_date::date END END AS nov_issued_date,
        raw_current_status AS current_status,
        CASE WHEN pg_input_is_valid(iso_current_status_date, 'date') THEN
             CASE WHEN iso_current_status_date::date BETWEEN DATE '1800-01-01' AND DATE '2199-12-31'
                  THEN iso_current_status_date::date END END AS current_status_date,
        raw_violation_status AS violation_status,
        CASE upper(raw_rent_impairing) WHEN 'Y' THEN true WHEN 'N' THEN false END AS rent_impairing,
        CASE WHEN raw_bin ~ '^[1-5][0-9]{6}$' THEN raw_bin END AS bin,
        CASE WHEN raw_bbl ~ '^[1-5][0-9]{9}$' THEN raw_bbl END AS supplied_bbl,
        CASE WHEN raw_source_updated_at ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$'
                  AND pg_input_is_valid(raw_source_updated_at, 'timestamptz')
             THEN raw_source_updated_at::timestamptz END AS source_updated_at
    FROM parsed
),
linked AS NOT MATERIALIZED (
    SELECT attributes.*,
        (supplied_bbl IS NOT NULL AND (
            (borough_code IS NOT NULL AND borough_code::text <> left(supplied_bbl, 1)) OR
            (tax_block IS NOT NULL AND lpad(tax_block::text, 5, '0') <> substring(supplied_bbl, 2, 5)) OR
            (tax_lot IS NOT NULL AND lpad(tax_lot::text, 4, '0') <> right(supplied_bbl, 4))
        )) AS bbl_conflict
    FROM attributes
),
normalized AS NOT MATERIALIZED (
    SELECT linked.*,
        CASE WHEN bbl_conflict THEN NULL
             WHEN supplied_bbl IS NOT NULL THEN supplied_bbl
             WHEN borough_code IS NOT NULL AND tax_block IS NOT NULL AND tax_lot IS NOT NULL
             THEN borough_code::text || lpad(tax_block::text, 5, '0') || lpad(tax_lot::text, 4, '0')
        END AS bbl
    FROM linked
)
