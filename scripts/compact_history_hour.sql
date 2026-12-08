-- One Wikimedia file per invocation. Disable parallel parsing to preserve physical line order
-- for the "first (raw_project, page_title) wins" rule in the history parser.
SELECT
    if(startsWith(raw_project, 'en'), 'en', 'vi') AS project,
    page_title,
    sum(source_views) AS views,
    sumIf(source_views, NOT endsWith(raw_project, '.m')) AS desktop_views,
    sumIf(source_views, endsWith(raw_project, '.m')) AS mobile_views,
    count() AS source_event_count
FROM
(
    SELECT raw_project, page_title, argMin(toUInt64(views_text), line_number) AS source_views
    FROM
    (
        SELECT
            fields[1] AS raw_project, fields[2] AS page_title,
            fields[3] AS views_text, fields[4] AS size_text, line_number
        FROM
        (
            SELECT
                splitByChar(' ', trimRight(line, '\r\n')) AS fields,
                rowNumberInAllBlocks() AS line_number
            FROM file({source:String}, 'LineAsString', 'line String')
            WHERE isValidUTF8(line)
        )
        WHERE length(fields) = 4 AND raw_project IN ('en', 'en.m', 'vi', 'vi.m')
    )
    WHERE page_title NOT IN ('', '-')
      AND NOT match(page_title, '[\\x00-\\x20\\x7F\\x{85}\\p{Z}]')
      AND length(views_text) <= 19 AND match(views_text, '^[0-9]+$')
      AND length(size_text) <= 19 AND match(size_text, '^[0-9]+$')
      AND toUInt64OrNull(views_text) <= 9223372036854775807
      AND toUInt64OrNull(size_text) <= 9223372036854775807
    GROUP BY raw_project, page_title
)
GROUP BY project, page_title
ORDER BY project, page_title
SETTINGS max_threads = 1, input_format_parallel_parsing = 0,
         max_memory_usage = 805306368, max_bytes_before_external_group_by = 268435456,
         output_format_parquet_compression_method = 'zstd'
FORMAT Parquet
