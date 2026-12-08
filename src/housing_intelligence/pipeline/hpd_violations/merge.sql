WITH {normalized},
changed AS (
    MERGE INTO silver.hpd_violations t
    USING normalized s ON t.violation_id = s.violation_id
    WHEN MATCHED AND (t.source_updated_at IS NULL OR s.source_updated_at >= t.source_updated_at)
        AND ROW(
            t.building_id, t.borough_code, t.house_number, t.street_name,
            t.zip_code, t.tax_block, t.tax_lot, t.violation_class,
            t.inspection_date, t.approved_date, t.original_certify_by_date, t.original_correct_by_date,
            t.new_certify_by_date, t.new_correct_by_date, t.certified_date, t.order_number,
            t.nov_id, t.nov_description, t.nov_issued_date, t.current_status,
            t.current_status_date, t.violation_status, t.rent_impairing, t.bin,
            t.bbl, t.source_updated_at
        )
        IS DISTINCT FROM ROW(
            s.building_id, s.borough_code, s.house_number, s.street_name,
            s.zip_code, s.tax_block, s.tax_lot, s.violation_class,
            s.inspection_date, s.approved_date, s.original_certify_by_date, s.original_correct_by_date,
            s.new_certify_by_date, s.new_correct_by_date, s.certified_date, s.order_number,
            s.nov_id, s.nov_description, s.nov_issued_date, s.current_status,
            s.current_status_date, s.violation_status, s.rent_impairing, s.bin,
            s.bbl, s.source_updated_at
        )
    THEN UPDATE SET
        building_id = s.building_id,
        borough_code = s.borough_code,
        house_number = s.house_number,
        street_name = s.street_name,
        zip_code = s.zip_code,
        tax_block = s.tax_block,
        tax_lot = s.tax_lot,
        violation_class = s.violation_class,
        inspection_date = s.inspection_date,
        approved_date = s.approved_date,
        original_certify_by_date = s.original_certify_by_date,
        original_correct_by_date = s.original_correct_by_date,
        new_certify_by_date = s.new_certify_by_date,
        new_correct_by_date = s.new_correct_by_date,
        certified_date = s.certified_date,
        order_number = s.order_number,
        nov_id = s.nov_id,
        nov_description = s.nov_description,
        nov_issued_date = s.nov_issued_date,
        current_status = s.current_status,
        current_status_date = s.current_status_date,
        violation_status = s.violation_status,
        rent_impairing = s.rent_impairing,
        bin = s.bin,
        bbl = s.bbl,
        source_updated_at = s.source_updated_at,
        updated_at = statement_timestamp(), source_import_run_id = %(run_id)s
    WHEN NOT MATCHED THEN INSERT (
        violation_id, building_id, borough_code, house_number,
        street_name, zip_code, tax_block, tax_lot,
        violation_class, inspection_date, approved_date, original_certify_by_date,
        original_correct_by_date, new_certify_by_date, new_correct_by_date, certified_date,
        order_number, nov_id, nov_description, nov_issued_date,
        current_status, current_status_date, violation_status, rent_impairing,
        bin, bbl, source_updated_at, ingested_at,
        updated_at, source_import_run_id
    ) VALUES (
        s.violation_id, s.building_id, s.borough_code, s.house_number,
        s.street_name, s.zip_code, s.tax_block, s.tax_lot,
        s.violation_class, s.inspection_date, s.approved_date, s.original_certify_by_date,
        s.original_correct_by_date, s.new_certify_by_date, s.new_correct_by_date, s.certified_date,
        s.order_number, s.nov_id, s.nov_description, s.nov_issued_date,
        s.current_status, s.current_status_date, s.violation_status, s.rent_impairing,
        s.bin, s.bbl, s.source_updated_at, statement_timestamp(),
        statement_timestamp(), %(run_id)s
    )
    RETURNING merge_action() AS action
)
SELECT count(*) FILTER (WHERE action = 'INSERT'),
       count(*) FILTER (WHERE action = 'UPDATE')
FROM changed;
