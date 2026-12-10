"""Scale test input: the bronze regularite CSV replicated N times, written to stdout (run_scale.sh streams it to S3).

Usage: scale_csv.py ONE_COPY.csv N ROWS_FILE
Header once, then N copies of the rows. Copy k (k = 0..N-1) appends ' #k' to the ARRIVAL station (gare_arrivee) for k >= 1, copy 0 is
unchanged. Why: silver deduplicates on (month, service, departure, arrival), so N identical copies would be collapsed back to 1x.
With the suffix every copy has its own keys and silver keeps every row, while the 104 routes of gold/routes_2025 become N x 104
distinct routes. The arrival station is used by silver only in that key and in the route name (it is not validated against a
list, and the station mapping uses departure stations only), unlike the departure station, which is matched with the attendance file.
The file is parsed and rewritten with the csv module (quotes and the line breaks inside comments stay valid); the BOM is kept.
ROWS_FILE receives the number of rows of ONE copy (the caller multiplies by N).
"""

import csv
import sys

ARRIVAL = 3  # column gare_arrivee
src, n, rows_file = sys.argv[1], int(sys.argv[2]), sys.argv[3]

with open(src, encoding="utf-8", newline="") as f:  # utf-8, not utf-8-sig: the BOM stays in the first header name, as in the original
    reader = csv.reader(f, delimiter=";", quotechar='"')
    header = next(reader)
    rows = list(reader)  # 12,907 rows (about 3 MB)
assert all(len(r) == len(header) for r in rows), "a row has a different number of columns than the header"

sys.stdout.reconfigure(encoding="utf-8", newline="")
out = csv.writer(sys.stdout, delimiter=";", quotechar='"', lineterminator="\r\n")
out.writerow(header)
for k in range(n):
    for row in rows:
        if k:
            row = row[:ARRIVAL] + [f"{row[ARRIVAL]} #{k}"] + row[ARRIVAL + 1:]
        out.writerow(row)
with open(rows_file, "w") as f:
    f.write(str(len(rows)))
