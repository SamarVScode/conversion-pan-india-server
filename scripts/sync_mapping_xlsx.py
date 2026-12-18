"""CLI script to sync the DC MAPPING sheet from an Excel workbook to Supabase."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Union

import openpyxl

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from core.supabase_store import SupabaseStore  # noqa: E402

DEFAULT_XLSX_PATH = SERVER_ROOT.parent / "PAN_INDIA_L4D _CONFIG_FILE.xlsx"
EXPECTED_COLUMNS = ("Source DC", "DC Code", "Mensa AL", "Mensa CL", "Zone")
REQUIRED_COLUMNS = ("Source DC", "DC Code")


def _parse_sheet_arg(sheet: Union[int, str]) -> Union[int, str]:
    if isinstance(sheet, int):
        return sheet
    s = str(sheet).strip()
    if s.isdigit():
        return int(s)
    return s


def load_mapping_rows(
    xlsx_path: Union[str, Path],
    sheet: Union[int, str] = 0,
) -> List[Dict[str, Any]]:
    """
    Read columns A:E (`Source DC`, `DC Code`, `Mensa AL`, `Mensa CL`, `Zone`)
    from sheet 0 (or the specified sheet) of `xlsx_path`.
    """
    path = Path(xlsx_path)
    if not path.is_file():
        raise FileNotFoundError(f"Mapping workbook not found: {path}")

    sheet_ref = _parse_sheet_arg(sheet)
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        if isinstance(sheet_ref, int):
            if sheet_ref < 0 or sheet_ref >= len(wb.worksheets):
                raise IndexError(
                    f"Sheet index {sheet_ref} out of range (workbook has {len(wb.worksheets)} sheets)"
                )
            ws = wb.worksheets[sheet_ref]
        else:
            if sheet_ref not in wb.sheetnames:
                raise KeyError(f"Sheet {sheet_ref!r} not found in {wb.sheetnames}")
            ws = wb[sheet_ref]

        row_iter = ws.iter_rows(min_col=1, max_col=5, values_only=True)
        header_row = next(row_iter, None)
        if header_row is None:
            raise ValueError(f"Sheet {ws.title!r} is empty")

        header_map: Dict[str, int] = {}
        for idx, cell in enumerate(header_row):
            name = str(cell or "").strip().lower()
            if name and name not in header_map:
                header_map[name] = idx

        col_indices: Dict[str, Optional[int]] = {
            col: header_map.get(col.lower()) for col in EXPECTED_COLUMNS
        }
        missing = [col for col in REQUIRED_COLUMNS if col_indices[col] is None]
        if missing:
            raise ValueError(
                f"Missing required column(s) {missing} in sheet {ws.title!r} A:E; "
                f"found headers: {[str(c or '').strip() for c in header_row]}"
            )

        rows: List[Dict[str, Any]] = []
        for raw in row_iter:
            if not any(v is not None and str(v).strip() != "" for v in raw):
                continue
            rows.append(
                {
                    col: (raw[idx] if idx is not None and idx < len(raw) else None)
                    for col, idx in col_indices.items()
                }
            )
        return rows
    finally:
        wb.close()


def sync_mapping_from_xlsx(
    xlsx_path: Union[str, Path] = DEFAULT_XLSX_PATH,
    *,
    sheet: Union[int, str] = 0,
    replace_all: bool = True,
    dry_run: bool = False,
    store: Optional[SupabaseStore] = None,
) -> Dict[str, int]:
    """Load DC mapping rows from `xlsx_path` and sync them into Supabase."""
    rows = load_mapping_rows(xlsx_path, sheet=sheet)
    if dry_run:
        return {"read": len(rows), "upserted": 0, "deleted": 0}

    client = store or SupabaseStore()
    if not client.is_configured():
        raise RuntimeError(
            "SupabaseStore is not configured (missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY)."
        )

    res = client.sync_dc_mapping(rows, replace_all=replace_all)
    return {
        "read": len(rows),
        "upserted": int(res.get("upserted", 0)),
        "deleted": int(res.get("deleted", 0)),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync DC MAPPING sheet (columns A:E) from an Excel workbook to Supabase."
    )
    parser.add_argument(
        "xlsx_path",
        nargs="?",
        default=str(DEFAULT_XLSX_PATH),
        help=f"Path to .xlsx workbook (default: {DEFAULT_XLSX_PATH})",
    )
    parser.add_argument(
        "--sheet",
        default="0",
        help="Sheet index (0-based) or sheet name to read (default: 0 / MAPPING)",
    )
    parser.add_argument(
        "--no-replace",
        action="store_true",
        help="Do not delete stale dc_mapping rows absent from the workbook",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Parse workbook and print row count without writing to Supabase",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    xlsx_path = Path(args.xlsx_path)

    try:
        summary = sync_mapping_from_xlsx(
            xlsx_path,
            sheet=args.sheet,
            replace_all=not args.no_replace,
            dry_run=args.dry_run,
        )
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    mode = "DRY RUN" if args.dry_run else f"replace_all={not args.no_replace}"
    print(f"Synced DC mapping from {xlsx_path} ({mode})")
    print(f"  Rows read: {summary['read']}")
    print(f"  Upserted:  {summary['upserted']}")
    print(f"  Deleted:   {summary['deleted']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
