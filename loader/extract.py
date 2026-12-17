"""Step 1 of the load: read every Graph_Project workbook into Parquet (bronze landing).

Reads each sheet with python-calamine, unpivots the old wide manual sheets, and writes one
Parquet file per (workbook, sheet family) with lineage columns. Also records each workbook's
docProps/core.xml (created, modified, authors) and SHA-256 for dim_source_file.

    python -m loader.extract --source /path/to/wetlands-dw --work /path/to/work [--jobs 4]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
import warnings
import zipfile
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from xml.etree import ElementTree

import pandas as pd

warnings.filterwarnings("ignore")

# Sheet families that are loaded (rule R-10: empty and one-off analysis sheets are skipped)
FAMILIES = {
    "WLE_GW", "DTW_GW", "WLE_SW", "DTW_SW",          # manual readings
    "GWl", "SWl", "GWlq", "SWlq",                    # logger water level (+ water quality)
    "STMl", "RD_BARl", "PPTl", "PPTl-Da", "PPTl-Mo", "PPTl-Yr",
    "RD_VST", "RD_ST",
}
WIDE = {"WLE_GW", "DTW_GW", "WLE_SW", "DTW_SW", "RD_ST"}
FILE_RE = re.compile(r"Graph_Project_(\d+)")


def find_workbooks(source: Path) -> list[Path]:
    """Workbooks sit one level down, in query-window folders named YYYYMMDD_YYYYMMDD."""
    files = [p for p in source.glob("*/*.xlsx")
             if not p.name.startswith("~$") and FILE_RE.search(p.name)
             and re.fullmatch(r"\d{8}_\d{8}", p.parent.name)]
    return sorted(files)


def core_props(path: Path) -> dict:
    ns = {"cp": "http://schemas.openxmlformats.org/package/2006/metadata/core-properties",
          "dc": "http://purl.org/dc/elements/1.1/", "dcterms": "http://purl.org/dc/terms/"}
    out = {"created": None, "modified": None, "creator": None, "last_modified_by": None}
    try:
        with zipfile.ZipFile(path) as z:
            root = ElementTree.fromstring(z.read("docProps/core.xml"))
        for key, tag in [("created", "dcterms:created"), ("modified", "dcterms:modified"),
                         ("creator", "dc:creator"), ("last_modified_by", "cp:lastModifiedBy")]:
            el = root.find(tag, ns)
            out[key] = el.text if el is not None else None
    except (KeyError, zipfile.BadZipFile):
        pass
    return out


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def family(sheet: str) -> str:
    return re.sub(r"\d+$", "", sheet.strip())


def read_workbook(path: Path, rel: str, idx: int, out_dir: Path) -> dict:
    from python_calamine import CalamineWorkbook
    for attempt in range(3):
        try:
            wb = CalamineWorkbook.from_path(str(path))
            break
        except OSError:
            if attempt == 2:
                raise
            time.sleep(2)
    sheets = []
    for sn in wb.sheet_names:
        rows = wb.get_sheet_by_name(sn).to_python(skip_empty_area=False)
        fam = family(sn)
        sheets.append({"sheet": sn, "family": fam, "nrows": max(len(rows) - 1, 0),
                       "loaded": fam in FAMILIES})
        if fam not in FAMILIES or len(rows) < 2:
            continue
        hdr = [str(h).strip() if h not in (None, "") else f"_c{i}" for i, h in enumerate(rows[0])]
        width = len(hdr)
        body = [list(r[:width]) + [None] * (width - len(r)) for r in rows[1:]]
        df = pd.DataFrame(body, columns=hdr)
        df = df.loc[:, [not c.startswith("_c") or df[c].notna().any() for c in df.columns]]
        df = df.replace("", None).dropna(how="all")
        df.columns = [c.replace("ISGS Num", "ISGS_Num") for c in df.columns]
        layout = "long"
        if fam in WIDE and "DT" in df.columns and "Code" not in df.columns:
            layout = "wide"
            idv = [c for c in ["DT", "ISGS_Num"] if c in df.columns]
            df = df.melt(id_vars=idv, var_name="Code", value_name="LevelX").dropna(subset=["LevelX"])
        if df.empty:
            continue
        df = df.astype(str).where(df.notna(), None)
        df.insert(0, "_layout", layout)
        df.insert(0, "_sheet", sn)
        df.insert(0, "_file", rel)
        fdir = out_dir / fam
        fdir.mkdir(parents=True, exist_ok=True)
        df.to_parquet(fdir / f"{idx:04d}_{re.sub(r'[^0-9A-Za-z]+', '_', sn)}.parquet", index=False)
    return {"file": rel, **core_props(path), "sha256": sha256(path), "sheets": sheets}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", required=True, type=Path, help="folder with the YYYYMMDD_YYYYMMDD export folders")
    ap.add_argument("--work", required=True, type=Path, help="scratch folder for the Parquet landing files")
    ap.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    ap.add_argument("--resume", action="store_true", help="keep workbooks already extracted (e.g. after an interruption)")
    ap.add_argument("--time-limit", type=float, default=0, help="stop starting new workbooks after this many seconds (use with --resume)")
    a = ap.parse_args(argv)
    raw_dir, done_dir = a.work / "raw", a.work / "done"
    if not a.resume:
        for d in (raw_dir, done_dir):
            if d.exists():
                for p in sorted(d.rglob("*")):
                    if p.is_file():
                        p.unlink()
    raw_dir.mkdir(parents=True, exist_ok=True)
    done_dir.mkdir(parents=True, exist_ok=True)
    files = find_workbooks(a.source)
    if not files:
        sys.exit(f"No Graph_Project_*.xlsx found under {a.source}/YYYYMMDD_YYYYMMDD/")
    todo = [(i, p) for i, p in enumerate(files) if not (done_dir / f"{i:04d}.json").exists()]
    print(f"extract: {len(files)} workbooks, {len(todo)} to read, {a.jobs} worker(s)", flush=True)
    t0 = time.time()
    with ProcessPoolExecutor(max_workers=a.jobs) as ex:
        futs = {}
        queue = list(todo)
        while queue and len(futs) < a.jobs * 2:
            i, p = queue.pop(0); futs[ex.submit(read_workbook, p, str(p.relative_to(a.source)), i, raw_dir)] = i
        n = 0
        while futs:
            fut = next(as_completed(futs)); i = futs.pop(fut)
            (done_dir / f"{i:04d}.json").write_text(json.dumps(fut.result()))
            n += 1
            if n % 25 == 0:
                print(f"  {n}/{len(todo)} workbooks  ({time.time() - t0:.0f}s)", flush=True)
            if queue and not (a.time_limit and time.time() - t0 > a.time_limit):
                i, p = queue.pop(0); futs[ex.submit(read_workbook, p, str(p.relative_to(a.source)), i, raw_dir)] = i
    left = len(files) - len(list(done_dir.glob("*.json")))
    if left:
        print(f"extract: stopped with {left} workbooks left; run again with --resume")
        sys.exit(3)
    meta = sorted((json.loads(p.read_text()) for p in done_dir.glob("*.json")), key=lambda m: m["file"])
    (a.work / "workbooks.json").write_text(json.dumps(meta, indent=1))
    print(f"extract: done in {time.time() - t0:.0f}s -> {raw_dir}")


if __name__ == "__main__":
    main()
