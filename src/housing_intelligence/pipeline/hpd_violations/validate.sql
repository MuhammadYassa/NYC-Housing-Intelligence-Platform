WITH {normalized},
duplicates AS MATERIALIZED (
    -- The duplicate grouping carries only keys, never the wide source rows.
    SELECT violation_id FROM normalized WHERE violation_id IS NOT NULL
    GROUP BY violation_id HAVING count(*) > 1
),
checked AS NOT MATERIALIZED (
    SELECT n.*, d.violation_id IS NOT NULL AS duplicate_id,
        (%(window_start)s::timestamptz IS NOT NULL AND
            (source_updated_at IS NULL OR source_updated_at < %(window_start)s
             OR source_updated_at >= %(window_end)s)) AS invalid_timestamp
    FROM normalized n LEFT JOIN duplicates d USING (violation_id)
)
SELECT count(*) AS received,
    count(*) FILTER (WHERE violation_id IS NOT NULL AND NOT duplicate_id AND NOT invalid_timestamp) AS valid,
    jsonb_build_object(
        'invalid_violation_id', count(*) FILTER (WHERE violation_id IS NULL),
        'duplicate_violation_id_rows', count(*) FILTER (WHERE duplicate_id),
        'invalid_source_updated_at', count(*) FILTER (WHERE invalid_timestamp)
    ) AS fatal,
    jsonb_build_object(
        'missing_building_id', count(*) FILTER (WHERE raw_building_id IS NULL),
        'missing_borough_code', count(*) FILTER (WHERE raw_borough_code IS NULL),
        'missing_house_number', count(*) FILTER (WHERE raw_house_number IS NULL),
        'missing_street_name', count(*) FILTER (WHERE raw_street_name IS NULL),
        'missing_zip_code', count(*) FILTER (WHERE raw_zip_code IS NULL),
        'missing_tax_block', count(*) FILTER (WHERE raw_tax_block IS NULL),
        'missing_tax_lot', count(*) FILTER (WHERE raw_tax_lot IS NULL),
        'missing_violation_class', count(*) FILTER (WHERE raw_violation_class IS NULL),
        'missing_inspection_date', count(*) FILTER (WHERE raw_inspection_date IS NULL),
        'missing_approved_date', count(*) FILTER (WHERE raw_approved_date IS NULL),
        'missing_original_certify_by_date', count(*) FILTER (WHERE raw_original_certify_by_date IS NULL),
        'missing_original_correct_by_date', count(*) FILTER (WHERE raw_original_correct_by_date IS NULL),
        'missing_new_certify_by_date', count(*) FILTER (WHERE raw_new_certify_by_date IS NULL),
        'missing_new_correct_by_date', count(*) FILTER (WHERE raw_new_correct_by_date IS NULL),
        'missing_certified_date', count(*) FILTER (WHERE raw_certified_date IS NULL),
        'missing_order_number', count(*) FILTER (WHERE raw_order_number IS NULL),
        'missing_nov_id', count(*) FILTER (WHERE raw_nov_id IS NULL),
        'missing_nov_description', count(*) FILTER (WHERE raw_nov_description IS NULL),
        'missing_nov_issued_date', count(*) FILTER (WHERE raw_nov_issued_date IS NULL),
        'missing_current_status', count(*) FILTER (WHERE raw_current_status IS NULL),
        'missing_current_status_date', count(*) FILTER (WHERE raw_current_status_date IS NULL),
        'missing_violation_status', count(*) FILTER (WHERE raw_violation_status IS NULL),
        'missing_rent_impairing', count(*) FILTER (WHERE raw_rent_impairing IS NULL),
        'missing_bin', count(*) FILTER (WHERE raw_bin IS NULL),
        'missing_bbl', count(*) FILTER (WHERE raw_bbl IS NULL)
    ) || jsonb_build_object(
        'invalid_building_id', count(*) FILTER (WHERE raw_building_id IS NOT NULL AND building_id IS NULL),
        'invalid_nov_id', count(*) FILTER (WHERE raw_nov_id IS NOT NULL AND nov_id IS NULL),
        'invalid_borough_code', count(*) FILTER (WHERE raw_borough_code IS NOT NULL AND borough_code IS NULL),
        'invalid_tax_block', count(*) FILTER (WHERE raw_tax_block IS NOT NULL AND tax_block IS NULL),
        'invalid_tax_lot', count(*) FILTER (WHERE raw_tax_lot IS NOT NULL AND tax_lot IS NULL),
        'invalid_inspection_date', count(*) FILTER (WHERE raw_inspection_date IS NOT NULL AND inspection_date IS NULL),
        'invalid_approved_date', count(*) FILTER (WHERE raw_approved_date IS NOT NULL AND approved_date IS NULL),
        'invalid_original_certify_by_date', count(*) FILTER (WHERE raw_original_certify_by_date IS NOT NULL AND original_certify_by_date IS NULL),
        'invalid_original_correct_by_date', count(*) FILTER (WHERE raw_original_correct_by_date IS NOT NULL AND original_correct_by_date IS NULL),
        'invalid_new_certify_by_date', count(*) FILTER (WHERE raw_new_certify_by_date IS NOT NULL AND new_certify_by_date IS NULL),
        'invalid_new_correct_by_date', count(*) FILTER (WHERE raw_new_correct_by_date IS NOT NULL AND new_correct_by_date IS NULL),
        'invalid_certified_date', count(*) FILTER (WHERE raw_certified_date IS NOT NULL AND certified_date IS NULL),
        'invalid_nov_issued_date', count(*) FILTER (WHERE raw_nov_issued_date IS NOT NULL AND nov_issued_date IS NULL),
        'invalid_current_status_date', count(*) FILTER (WHERE raw_current_status_date IS NOT NULL AND current_status_date IS NULL),
        'invalid_bin', count(*) FILTER (WHERE raw_bin IS NOT NULL AND bin IS NULL),
        'invalid_rent_impairing', count(*) FILTER (WHERE raw_rent_impairing IS NOT NULL AND rent_impairing IS NULL),
        'malformed_bbl', count(*) FILTER (WHERE raw_bbl IS NOT NULL AND supplied_bbl IS NULL),
        'bbl_conflict', count(*) FILTER (WHERE bbl_conflict),
        'unresolved_bbl', count(*) FILTER (WHERE bbl IS NULL),
        'unexpected_violation_class', count(*) FILTER (WHERE violation_class NOT IN ('A',
            'B',
            'C',
            'I')),
        'unexpected_violation_status', count(*) FILTER (WHERE violation_status NOT IN ('Open',
            'Close')),
        'unexpected_current_status', count(*) FILTER (WHERE current_status NOT IN (
            'CERTIFICATION POSTPONMENT DENIED',
            'CERTIFICATION POSTPONMENT GRANTED',
            'CIV14 MAILED',
            'COMPLIED IN ACCESS AREA',
            'DEFECT LETTER ISSUED',
            'FALSE CERTIFICATION',
            'FIRST NO ACCESS TO RE- INSPECT VIOLATION',
            'INFO NOV SENT OUT',
            'INVALID CERTIFICATION',
            'LEAD DOCS SUBMITTED, ACCEPTABLE',
            'LEAD DOCS SUBMITTED, NOT ACCEPTABLE',
            'NOT COMPLIED WITH',
            'NOTICE OF ISSUANCE SENT TO TENANT',
            'NOV CERTIFIED LATE',
            'NOV CERTIFIED ON TIME',
            'NOV SENT OUT',
            'SECOND NO ACCESS TO RE-INSPECT VIOLATION',
            'VIOLATION CLOSED',
            'VIOLATION DISMISSED',
            'VIOLATION OPEN',
            'VIOLATION REOPEN',
            'VIOLATION WILL BE REINSPECTED'))
    ) AS warnings
FROM checked;
