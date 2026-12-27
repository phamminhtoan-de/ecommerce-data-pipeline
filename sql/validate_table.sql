SELECT
    COALESCE(SUM(key_rows), 0) AS total_rows,
    COALESCE(SUM(CASE WHEN {null_condition} THEN key_rows ELSE 0 END), 0) AS null_rows,
    COUNT(CASE WHEN key_rows > 1 THEN 1 END) AS duplicate_groups
FROM (
    SELECT {keys}, COUNT(*) AS key_rows
    FROM {table}
    GROUP BY {keys}
) AS grouped_keys
