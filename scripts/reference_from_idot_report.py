"""Build the loader's reference CSVs from the text of an ISGS annual report for IDOT sites.

    pdftotext -layout report.pdf report.txt
    python scripts/reference_from_idot_report.py report.txt --year 2026 --out reference/

Writes:
  sites.csv                       Table 1: site number, name, type, road project, FA #, sequence #, county
  hydrology_area_<year>.csv       Table 2: target area and areas meeting each criterion
  growing_season.csv              1987 method: MRCC median dates (same month/day every year, 2003..year)
                                  2010 method: start date printed for <year>; end = 1987 median end date
  report_well_criteria_<year>.csv per-site "Well locations meeting wetland hydrology criteria" (Y/N)
  report_gauge_criteria_<year>.csv per-site "Surface-water gauge elevations meeting ... criteria" (m)

The report layout is parsed with regular expressions; check the printed counts after each run.
"""
import argparse
import csv
import datetime as dt
import re
from pathlib import Path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("text", type=Path)
    ap.add_argument("--year", type=int, default=2026)
    ap.add_argument("--first-year", type=int, default=2003)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    T = a.text.read_text().split("\n")
    txt = "\n".join(T)
    Y = a.year

    # Table 1
    t1 = next(i for i, l in enumerate(T) if l.strip().startswith("Table 1.") and "...." not in l)
    t2 = next(i for i, l in enumerate(T) if l.strip().startswith("Table 2.") and i > t1 and "...." not in l)
    sites = []
    for l in T[t1:t2]:
        m = re.match(r"^\s+(\d{2})\s{2,}(.+?)\s{2,}(.+?)\s{2,}(.+?)\s{2,}(.+?)\s{2,}(\S+)\s{2,}(.+?)\s*$", l)
        if m:
            sites.append(m.groups())
    na = lambda v: None if v == "N/A" else v
    with open(a.out / "sites.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["isgs_site_num", "site_name", "site_type", "road_project", "fa_number", "sequence_number", "county",
                    "program_code", "monitoring_status"])
        for s in sites:
            w.writerow([int(s[0]), s[1], s[2], na(s[3]), na(s[4]), s[5], s[6], "IDOT", "active"])

    # Table 2
    areas = []
    for l in T[t2:t2 + 60]:
        m = re.match(r"^\s+(\d{2})\s{2,}(.+?)\s{2,}(N/A|[\d.,]+)\s+(N/A|[\d.,]+)" + r"\s+([\d.,]+)" * 6 + r"\s*$", l)
        if m:
            areas.append(m.groups())
    num = lambda v: None if v in ("N/A", "NR") else float(v.replace(",", ""))
    with open(a.out / f"hydrology_area_{Y}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["isgs_site_num", "target_compensation_area_ha", "criterion_code", "area_ha"])
        for r in areas:
            for code, v in [("1987_5PCT", r[4]), ("1987_12_5PCT", r[6]), ("2010_14DAYS", r[8])]:
                w.writerow([int(r[0]), num(r[2]), code, num(v)])
    order = [int(r[0]) for r in areas]

    # growing-season paragraphs: one per site, in the order of Table 2
    pat = (r"The median date that the growing season begins in (?:nearby )?(.+?), is (\w+ \d+),? and\s+(?:the\s+)?(?:season\s+)?"
           r"lasts\s+(\d+)\s+days.*?Using\s+the\s+2010\s+Midwest\s+Region\s+Supplement\s+\(USACE\s+2010\),\s+(\w+\s+\d+)\s+was\s+"
           rf"the\s+start(?:ing)?\s+date\s+of\s+the\s+{Y}\s+growing\s+season,?\s+based\s+on\s+(.+?)(?:\(|\.\n)")
    paras = [(txt[:m.start()].count("\n"),) + tuple(re.sub(r"\s+", " ", g).strip() for g in m.groups())
             for m in re.finditer(pat, txt, re.S)]
    assert len(paras) == len(order), (len(paras), len(order))
    rows = []
    for site, (line, place, med, length, s2010, basis) in zip(order, paras):
        st = dt.datetime.strptime(f"{med} {Y}", "%B %d %Y").date()
        L = int(length)
        en = st + dt.timedelta(days=L - 1)
        s10 = dt.datetime.strptime(f"{s2010} {Y}", "%B %d %Y").date()
        for y in range(a.first_year, Y + 1):
            b = st.replace(year=y)
            rows.append([site, y, "1987_MRCC_28F_MEDIAN", b, L, b + dt.timedelta(days=L - 1),
                         f"MRCC median dates for {place} as printed in the {Y} IDOT report; applied to every year"])
        rows.append([site, Y, "2010_SOIL_TEMP_5C", s10, (en - s10).days + 1, en,
                     f"Start from the {Y} IDOT report ({basis}); end set to the 1987 median end date (the report gives no end date)"])
    with open(a.out / "growing_season.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["isgs_site_num", "calendar_year", "method", "start_date", "length_days", "end_date", "note"])
        w.writerows(rows)

    # published criteria tables (used to check the warehouse's own computation)
    plines = [p[0] for p in paras]
    site_at = lambda i: order[max(j for j, l in enumerate(plines) if l < i)]
    def area_at(i):          # multi-area sites (Site 99): nearest preceding "Area N"
        for j in range(i, max(i - 400, 0), -1):
            m = re.search(r"Area (\d+)\b", T[j])
            if m:
                return m.group(1)
    wells, gauges = [], []
    for i, l in enumerate(T):
        if "Well locations meeting wetland hydrology criteria" in l:
            s = site_at(i); pre = f"{area_at(i)}-" if s == 99 else ""
            j = i + 2
            while j < len(T) and not T[j].strip().startswith("Y –"):
                m = re.match(r"^\s+(\S+(?: \S+)?)\s{2,}([YN]|n/a)\s+([YN]|n/a)\s+([YN]|n/a)\s*$", T[j])
                if m:
                    wells.append([s, pre + m.group(1)] + list(m.groups()[1:]))
                j += 1
        if "Surface-water gauge elevations meeting wetland hydrology criteria" in l:
            s = site_at(i); pre = f"{area_at(i)}-" if s == 99 else ""
            j = i + 2
            while j < len(T) and T[j].strip() and not T[j].strip().startswith(("*", "n/a")):
                m = re.match(r"^\s+(.+?)\s{2,}(n/a|[\d.]+ m)\D.*?\s{2,}(n/a|[\d.]+ m)\D.*?\s{2,}(n/a|[\d.]+ m)", T[j])
                if m:
                    gauges.append([s, pre + m.group(1)] + [x.replace(" m", "") for x in m.groups()[1:]])
                j += 1
    with open(a.out / f"report_well_criteria_{Y}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["isgs_site_num", "location_id", "meets_1987_5PCT", "meets_1987_12_5PCT", "meets_2010_14DAYS"])
        w.writerows(wells)
    with open(a.out / f"report_gauge_criteria_{Y}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["isgs_site_num", "gauge_id", "elev_1987_5PCT_m", "elev_1987_12_5PCT_m", "elev_2010_14DAYS_m"])
        w.writerows(gauges)
    print(f"sites {len(sites)}, areas {len(areas)}, growing-season rows {len(rows)}, "
          f"report wells {len(wells)}, report gauges {len(gauges)}")


if __name__ == "__main__":
    main()
