import argparse
import csv
from datetime import date

from database import connection


QUERY = """
WITH bounds AS (
    SELECT %(export_date)s::date::timestamp AS start_sgt,
           (%(export_date)s::date + 1)::timestamp AS end_sgt
),
minutes AS (
    SELECT generate_series(
        start_sgt, end_sgt - INTERVAL '1 minute', INTERVAL '1 minute'
    ) AS local_minute
    FROM bounds
),
readings AS (
    SELECT
        DATE_TRUNC('minute', r.reading_datetime AT TIME ZONE 'Asia/Singapore')
            AS local_minute,
        CASE
            WHEN r.location_id = '16032'
                 AND r.reading_datetime <
                     (TIMESTAMP '2026-10-23 00:00:00' AT TIME ZONE 'Asia/Singapore')
                THEN 'AMA KENG SITE'
            WHEN r.location_id = '16032' OR r.location_name ILIKE '%%Tengah Garden%%'
                THEN 'BLK 132B Tengah Garden Avenue'
            ELSE r.location_name
        END AS export_location,
        r.reading_value
    FROM public.meter_readings AS r
    CROSS JOIN bounds AS b
    WHERE r.reading_datetime >= (b.start_sgt AT TIME ZONE 'Asia/Singapore')
      AND r.reading_datetime <  (b.end_sgt AT TIME ZONE 'Asia/Singapore')
)
SELECT
    TO_CHAR(m.local_minute, 'DD MON YY') AS "Date",
    TO_CHAR(m.local_minute, 'HH24:MI') AS "Time",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'Singapore Sports School'))::numeric, 1)
        AS "Singapore Sports School",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 120 Serangoon North Ave 1'))::numeric, 1)
        AS "BLK 120 Serangoon North Ave 1",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 838 Hougang Central'))::numeric, 1)
        AS "BLK 838 Hougang Central",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 558 Jurong West Street 42'))::numeric, 1)
        AS "BLK 558 Jurong West Street 42",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'Jurong Safra, Block C'))::numeric, 1)
        AS "Jurong Safra, Block C",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'AMA KENG SITE'))::numeric, 1)
        AS "AMA KENG SITE",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 19 Balam Road'))::numeric, 1)
        AS "BLK 19 Balam Road",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'Norcom II Tower 4'))::numeric, 1)
        AS "Norcom II Tower 4",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'Blk 444 Choa Chu Kang Avenue 4'))::numeric, 1)
        AS "Blk 444 Choa Chu Kang Avenue 4",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 654B Punggol Drive'))::numeric, 1)
        AS "BLK 654B Punggol Drive",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 132B Tengah Garden Avenue'))::numeric, 1)
        AS "BLK 132B Tengah Garden Avenue",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'BLK 206A Punggol Place'))::numeric, 1)
        AS "BLK 206A Punggol Place",
    ROUND((MAX(r.reading_value) FILTER (WHERE r.export_location = 'Woodlands 11'))::numeric, 1)
        AS "Woodlands 11"
FROM minutes AS m
LEFT JOIN readings AS r USING (local_minute)
GROUP BY m.local_minute
ORDER BY m.local_minute;
"""


def main():
    parser = argparse.ArgumentParser(description="Export one Singapore calendar day.")
    parser.add_argument("export_date", metavar="YYYY-MM-DD")
    args = parser.parse_args()
    try:
        export_date = date.fromisoformat(args.export_date)
        if export_date.isoformat() != args.export_date:
            raise ValueError
    except ValueError:
        parser.error("Enter a valid date in YYYY-MM-DD format.")

    output_file = f"Noise_{export_date.isoformat()}.csv"
    with connection() as conn, conn.cursor() as cur:
        cur.execute(QUERY, {"export_date": export_date})
        headers = [column[0] for column in cur.description]
        rows = cur.fetchall()

    if len(rows) != 1440:
        raise RuntimeError(f"Expected 1440 minute rows, got {len(rows)}.")

    with open(output_file, "w", newline="", encoding="utf-8-sig") as file:
        writer = csv.writer(file)
        writer.writerow(headers)
        writer.writerows(rows)

    populated = sum(any(value is not None for value in row[2:]) for row in rows)
    print(f"Exported {output_file}: {len(rows)} minute rows.")
    print(f"Minutes with at least one reading: {populated}/{len(rows)}.")
    if not populated:
        print("WARNING: No readings matched the export columns for this date.")


if __name__ == "__main__":
    main()
