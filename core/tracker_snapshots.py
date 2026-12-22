"""
Tracker Snapshot Store (Supabase Storage + Render Local Disk Cache)
==================================================================
Extracts 5 columns (ShipmentId, AgentName, CasperFHRID, DC, Source_DC) from
D-1 Conversion Tracker regional tabs (North, South, East, West) into compressed
`YYYY-MM-DD.tsv.gz` snapshots stored in Supabase Storage (`tracker-agent-map`)
and cached on local disk under CACHE_DIR/tracker_snapshots/.

Matches E2E Task tracking IDs by streaming cached snapshots newest -> oldest
(~5-8 MB RAM), keeping strictly the last mapped (agent_name, casper_fhr_id).
"""

from __future__ import annotations

import gzip
import html
import logging
import os
import re
import time
import zipfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
from xml.etree import ElementTree as ET
import requests

from config.settings import CACHE_DIR
import core.supabase_store as _sb_store
from core.supabase_store import normalize_iso_date

log = logging.getLogger("conversion_report_server.tracker_snapshots")

DEFAULT_BUCKET = os.getenv("TRACKER_STORAGE_BUCKET", "tracker-agent-map")
TRACKER_SNAPSHOT_RETENTION_DAYS = int(os.getenv("TRACKER_SNAPSHOT_RETENTION_DAYS", "10"))

TARGET_TABS_LOWER = ("north", "south", "east", "west")

_COLUMN_ALIASES: Dict[str, Tuple[str, ...]] = {
    "shipment_id": ("shipmentid", "shipment_id", "trackingid", "tracking_id", "trackingno", "awb", "awbno"),
    "agent_name": ("agentname", "agent_name", "deliveryagent", "ridername", "name"),
    "casper_fhr_id": ("casperfhrid", "casper_fhr_id", "casperid", "casper_id", "fhrid", "agentid", "agent_id"),
    "dc": ("dc", "minidc", "mini_dc", "dexter", "dexterdc", "subdc"),
    "source_dc": ("sourcedc", "source_dc", "parentdc", "parent_dc"),
}

_RE_SNAPSHOT_FILE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.tsv\.gz$")
_RE_COL_LETTERS = re.compile(r"^[A-Z]+")
_RE_TAG_STRIP = re.compile(r"<[^>]+>")
_RE_INLINE_TEXT = re.compile(r"<is[^>]*>(.*?)</is>", re.S)
_RE_VAL_TEXT = re.compile(r"<v>(.*?)</v>", re.S)
_RE_SHARED_FLAG = re.compile(r'\bt="s"')


def _clean_key(raw: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(raw or "").strip().lower())


def _clean_tsv(val: Optional[str]) -> str:
    if not val:
        return ""
    return str(val).replace("\t", " ").replace("\r", " ").replace("\n", " ").strip()


def _load_shared_strings(z: zipfile.ZipFile) -> List[str]:
    if "xl/sharedStrings.xml" not in z.namelist():
        return []
    sst: List[str] = []
    with z.open("xl/sharedStrings.xml") as f:
        for _, si_el in ET.iterparse(f, events=("end",)):
            if si_el.tag.endswith("}si") or si_el.tag == "si":
                sst.append("".join(si_el.itertext()))
                si_el.clear()
    return sst


def _decode_inner_value(attrs: str, inner: str, sst: List[str]) -> str:
    if "<is" in inner:
        m = _RE_INLINE_TEXT.search(inner)
        txt = m.group(1) if m else inner
        if "<" in txt:
            txt = _RE_TAG_STRIP.sub("", txt)
        if "&" in txt:
            txt = html.unescape(txt)
        return txt.strip()

    m = _RE_VAL_TEXT.search(inner)
    if not m:
        return ""
    raw_v = m.group(1).strip()
    if not raw_v:
        return ""
    if _RE_SHARED_FLAG.search(attrs):
        try:
            return sst[int(raw_v)].strip()
        except Exception:
            return ""
    if "&" in raw_v:
        raw_v = html.unescape(raw_v)
    if raw_v.endswith(".0") and raw_v[:-2].isdigit():
        raw_v = raw_v[:-2]
    return raw_v


def has_regional_tracker_tabs(xlsx_path: Path) -> bool:
    """Fast check (<5ms) whether workbook contains North/South/East/West tracker tabs."""
    p = Path(xlsx_path)
    if not p.exists():
        return False
    try:
        with zipfile.ZipFile(str(p), "r") as z:
            if "xl/workbook.xml" not in z.namelist():
                return False
            wb_xml = ET.fromstring(z.read("xl/workbook.xml"))
            names = {(sh.attrib.get("name") or "").strip().lower() for sh in wb_xml.findall(".//{*}sheet")}
            return any(t in names for t in TARGET_TABS_LOWER)
    except Exception:
        return False


def iter_regional_tracker_rows(
    xlsx_path: Path,
    progress_cb: Optional[Callable[[str, int], None]] = None,
) -> Iterable[Tuple[str, str, str, str, str]]:
    """
    Stream (shipment_id, agent_name, casper_fhr_id, dc, source_dc) across North/South/East/West.
    Uses 4 MB chunked </row> framing so RAM stays flat (~25 MB) on 150+ MB workbooks.
    """
    with zipfile.ZipFile(str(xlsx_path), "r") as z:
        sst = _load_shared_strings(z)
        wb_xml = ET.fromstring(z.read("xl/workbook.xml"))
        rels_xml = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
        rid_map = {el.attrib["Id"]: el.attrib["Target"].lstrip("/") for el in rels_xml}

        found_sheets: List[Tuple[str, str]] = []
        for sh in wb_xml.findall(".//{*}sheet"):
            name = (sh.attrib.get("name") or "").strip()
            if name.lower() in TARGET_TABS_LOWER:
                rid = sh.attrib["{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"]
                tgt = rid_map.get(rid, "")
                path = tgt if tgt.startswith("xl/") else f"xl/{tgt}"
                if path in z.namelist():
                    found_sheets.append((name, path))

        if not found_sheets:
            return

        total_yielded = 0
        for tab_name, sheet_xml in found_sheets:
            col_for_field: Dict[str, str] = {}
            field_for_col: Dict[str, str] = {}
            cell_pat: Optional[re.Pattern[str]] = None
            tab_count = 0

            with z.open(sheet_xml) as f:
                buf = b""
                while True:
                    chunk = f.read(4 * 1024 * 1024)
                    if not chunk and not buf:
                        break
                    buf += chunk
                    parts = buf.split(b"</row>")
                    buf = parts.pop() if chunk else b""

                    for raw_row in parts:
                        if cell_pat is None:
                            row_start = raw_row.find(b"<row")
                            if row_start == -1:
                                continue
                            hdr_el = ET.fromstring(raw_row[row_start:] + b"</row>")
                            for c_el in hdr_el:
                                m_col = _RE_COL_LETTERS.match(c_el.attrib.get("r", ""))
                                if not m_col:
                                    continue
                                col = m_col.group(0)
                                txt = "".join(c_el.itertext()).strip()
                                if c_el.attrib.get("t") == "s" and txt.isdigit():
                                    txt = sst[int(txt)]
                                h = _clean_key(txt)
                                for field, aliases in _COLUMN_ALIASES.items():
                                    if field not in col_for_field and h in aliases:
                                        col_for_field[field] = col
                                        field_for_col[col] = field
                            if "shipment_id" not in col_for_field or "agent_name" not in col_for_field:
                                raise RuntimeError(
                                    f"Tab '{tab_name}' missing required ShipmentId or AgentName header."
                                )
                            cols_alt = "|".join(sorted(field_for_col.keys(), key=len, reverse=True))
                            cell_pat = re.compile(
                                rf'<c r="({cols_alt})\d+"([^>]*)(?<!/)>(.*?)</c>',
                                re.S,
                            )
                            continue

                        s = raw_row.decode("utf-8", "ignore")
                        sid = agent = fhr = dc = sdc = ""
                        for col, attrs, inner in cell_pat.findall(s):
                            field = field_for_col.get(col)
                            if not field:
                                continue
                            val = _decode_inner_value(attrs, inner, sst)
                            if field == "shipment_id":
                                sid = val
                            elif field == "agent_name":
                                agent = val
                            elif field == "casper_fhr_id":
                                fhr = val
                            elif field == "dc":
                                dc = val
                            elif field == "source_dc":
                                sdc = val

                        c_sid = _clean_tsv(sid)
                        c_agent = _clean_tsv(agent)
                        if c_sid and c_agent:
                            total_yielded += 1
                            tab_count += 1
                            yield (c_sid, c_agent, _clean_tsv(fhr), _clean_tsv(dc), _clean_tsv(sdc))

            log.info("Tracker parser finished '%s': %d rows (cum=%d)", tab_name, tab_count, total_yielded)
            if progress_cb:
                progress_cb(tab_name, total_yielded)


class TrackerSnapshotStore:
    """Manages compressed daily tracker snapshots in Supabase Storage + local disk cache."""

    def __init__(
        self,
        url: Optional[str] = None,
        service_role_key: Optional[str] = None,
        bucket: Optional[str] = None,
        cache_dir: Optional[Path] = None,
        timeout: int = 120,
    ) -> None:
        self.url = (url if url is not None else _sb_store.SUPABASE_URL).strip().rstrip("/")
        self.key = (service_role_key if service_role_key is not None else _sb_store.SUPABASE_SERVICE_ROLE_KEY).strip()
        self.bucket = (bucket or DEFAULT_BUCKET).strip()
        self.cache_dir = Path(cache_dir) if cache_dir is not None else (CACHE_DIR / "tracker_snapshots")
        self.timeout = timeout
        self._session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)

    def is_configured(self) -> bool:
        return bool(self.url and self.key)

    def _headers(self, extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
        h = {
            "apikey": self.key,
            "Authorization": f"Bearer {self.key}",
        }
        if extra:
            h.update(extra)
        return h

    def ensure_bucket(self) -> None:
        if not self.is_configured():
            raise RuntimeError("Supabase Storage not configured.")
        r = self._session.get(
            f"{self.url}/storage/v1/bucket/{self.bucket}",
            headers=self._headers(),
            timeout=20,
        )
        if r.status_code == 200:
            return
        cr = self._session.post(
            f"{self.url}/storage/v1/bucket",
            headers=self._headers({"Content-Type": "application/json"}),
            json={"id": self.bucket, "name": self.bucket, "public": False},
            timeout=20,
        )
        if cr.status_code not in (200, 201, 409):
            raise RuntimeError(f"Failed creating bucket '{self.bucket}': HTTP {cr.status_code} {cr.text[:250]}")

    def list_remote_snapshots(self) -> List[str]:
        """Return available snapshot dates (`YYYY-MM-DD`) sorted newest -> oldest."""
        if not self.is_configured():
            return []
        try:
            r = self._session.post(
                f"{self.url}/storage/v1/object/list/{self.bucket}",
                headers=self._headers({"Content-Type": "application/json"}),
                json={"prefix": "", "limit": 200, "sortBy": {"column": "name", "order": "desc"}},
                timeout=20,
            )
            if r.status_code != 200:
                log.warning("list_remote_snapshots HTTP %s: %s", r.status_code, r.text[:200])
                return []
            dates: List[str] = []
            for obj in r.json() or []:
                m = _RE_SNAPSHOT_FILE.match(obj.get("name") or "")
                if m:
                    dates.append(m.group(1))
            dates.sort(reverse=True)
            return dates
        except Exception as exc:
            log.warning("list_remote_snapshots error: %s", exc)
            return []

    def _local_path(self, iso_date: str) -> Path:
        return self.cache_dir / f"{iso_date}.tsv.gz"

    def _ensure_local_snapshot(self, iso_date: str) -> Optional[Path]:
        """Return cached local `.tsv.gz` path, downloading once from Supabase Storage if missing."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        local_p = self._local_path(iso_date)
        if local_p.exists() and local_p.stat().st_size > 0:
            return local_p
        if not self.is_configured():
            return None

        tmp_p = self.cache_dir / f"{iso_date}.tsv.gz.part"
        dl_url = f"{self.url}/storage/v1/object/{self.bucket}/{iso_date}.tsv.gz"
        for attempt in range(3):
            try:
                with self._session.get(
                    dl_url,
                    headers=self._headers({"Accept-Encoding": "identity"}),
                    stream=True,
                    timeout=(15, self.timeout),
                ) as resp:
                    if resp.status_code == 404:
                        return None
                    if resp.status_code != 200:
                        raise RuntimeError(f"HTTP {resp.status_code}")
                    with open(tmp_p, "wb") as out_f:
                        for chunk in resp.iter_content(chunk_size=1024 * 256):
                            if chunk:
                                out_f.write(chunk)
                tmp_p.replace(local_p)
                log.info("Cached tracker snapshot locally: %s (%0.2f MB)", local_p.name, local_p.stat().st_size / (1024 * 1024))
                return local_p
            except Exception as exc:
                tmp_p.unlink(missing_ok=True)
                if attempt < 2:
                    time.sleep(1.0 * (attempt + 1))
                else:
                    log.warning("Failed downloading snapshot %s.tsv.gz: %s", iso_date, exc)
        return None

    def extract_and_upload_from_workbook(
        self,
        xlsx_path: Path,
        report_date: Any,
        prune_old: bool = True,
    ) -> Optional[Dict[str, Any]]:
        """
        If `xlsx_path` contains North/South/East/West tabs, stream 5 columns into
        `CACHE_DIR/tracker_snapshots/YYYY-MM-DD.tsv.gz` and upload to Supabase Storage.
        """
        p = Path(xlsx_path)
        iso_date = normalize_iso_date(report_date)
        if not iso_date or not has_regional_tracker_tabs(p):
            return None

        self.cache_dir.mkdir(parents=True, exist_ok=True)
        local_gz = self._local_path(iso_date)
        tmp_gz = self.cache_dir / f"{iso_date}.tsv.gz.tmp"
        rows_written = 0

        try:
            with open(tmp_gz, "wb") as raw_fh:
                with gzip.GzipFile(filename=f"{iso_date}.tsv", mode="wb", fileobj=raw_fh, compresslevel=6, mtime=0) as gz_bin:
                    for sid, agent, fhr, dc, sdc in iter_regional_tracker_rows(p):
                        gz_bin.write(f"{sid}\t{agent}\t{fhr}\t{dc}\t{sdc}\n".encode("utf-8"))
                        rows_written += 1

            if rows_written == 0:
                tmp_gz.unlink(missing_ok=True)
                return {"report_date": iso_date, "rows_written": 0, "uploaded": False}

            tmp_gz.replace(local_gz)
            size_bytes = local_gz.stat().st_size

            uploaded = False
            if self.is_configured():
                self.ensure_bucket()
                upload_url = f"{self.url}/storage/v1/object/{self.bucket}/{iso_date}.tsv.gz"
                for attempt in range(3):
                    try:
                        with open(local_gz, "rb") as fh:
                            resp = self._session.post(
                                upload_url,
                                headers=self._headers({
                                    "Content-Type": "application/gzip",
                                    "x-upsert": "true",
                                }),
                                data=fh,
                                timeout=self.timeout,
                            )
                        if resp.status_code not in (200, 201):
                            raise RuntimeError(f"Storage upload HTTP {resp.status_code}: {resp.text[:250]}")
                        uploaded = True
                        break
                    except Exception as exc:
                        if attempt < 2:
                            time.sleep(1.5 * (attempt + 1))
                        else:
                            log.warning("Upload of %s.tsv.gz failed (local cache still saved): %s", iso_date, exc)

            if prune_old:
                self.prune_expired_snapshots(iso_date)

            return {
                "report_date": iso_date,
                "rows_written": rows_written,
                "size_mb": round(size_bytes / (1024 * 1024), 2),
                "uploaded": uploaded,
            }
        finally:
            tmp_gz.unlink(missing_ok=True)

    def prune_expired_snapshots(self, reference_date_iso: Any = None) -> int:
        ref_iso = normalize_iso_date(reference_date_iso) if reference_date_iso else date.today().isoformat()
        if not ref_iso:
            return 0
        cutoff = (date.fromisoformat(ref_iso) - timedelta(days=TRACKER_SNAPSHOT_RETENTION_DAYS)).isoformat()
        removed = 0

        if self.cache_dir.exists():
            for f in self.cache_dir.iterdir():
                m = _RE_SNAPSHOT_FILE.match(f.name)
                if m and m.group(1) < cutoff:
                    f.unlink(missing_ok=True)
                    removed += 1

        if self.is_configured():
            for dt in self.list_remote_snapshots():
                if dt < cutoff:
                    try:
                        self._session.delete(
                            f"{self.url}/storage/v1/object/{self.bucket}/{dt}.tsv.gz",
                            headers=self._headers(),
                            timeout=20,
                        )
                        removed += 1
                    except Exception as exc:
                        log.warning("Could not prune remote snapshot %s.tsv.gz: %s", dt, exc)
        return removed

    def match_tracking_ids(
        self,
        tracking_ids: Sequence[str],
        only_dates: Optional[Sequence[str]] = None,
    ) -> Dict[str, Tuple[str, str]]:
        """
        Walk snapshots newest -> oldest, streaming lines (~5-8 MB RAM).
        Returns `{tracking_id: (agent_name, casper_fhr_id)}` strictly keeping the
        last mapped agent per tracking ID.
        """
        targets: Set[str] = {str(s).strip() for s in tracking_ids if str(s or "").strip()}
        matched: Dict[str, Tuple[str, str]] = {}
        if not targets:
            return matched

        if only_dates is not None:
            candidate_dates = sorted(
                {d for d in (normalize_iso_date(x) for x in only_dates) if d},
                reverse=True,
            )
        else:
            local_dates = set()
            if self.cache_dir.exists():
                for f in self.cache_dir.iterdir():
                    m = _RE_SNAPSHOT_FILE.match(f.name)
                    if m and f.stat().st_size > 0:
                        local_dates.add(m.group(1))
            remote_dates = set(self.list_remote_snapshots()) if self.is_configured() else set()
            candidate_dates = sorted(local_dates | remote_dates, reverse=True)[:TRACKER_SNAPSHOT_RETENTION_DAYS]

        for rdate in candidate_dates:
            local_p = self._ensure_local_snapshot(rdate)
            if local_p is None or not local_p.exists():
                continue
            try:
                with gzip.open(local_p, "rt", encoding="utf-8", errors="ignore") as gz:
                    for line in gz:
                        line = line.rstrip("\r\n")
                        if not line:
                            continue
                        parts = line.split("\t")
                        sid = parts[0] if parts else ""
                        if sid in targets and sid not in matched:
                            agent = parts[1] if len(parts) > 1 else ""
                            fhr = parts[2] if len(parts) > 2 else ""
                            if agent:
                                matched[sid] = (agent, fhr)
            except Exception as exc:
                log.warning("Failed streaming cached snapshot %s: %s", local_p.name, exc)
            if len(matched) == len(targets):
                break

        return matched
