#!/usr/bin/env python3
"""
MediaWiki SQL Dump Parser for Stretch Goal: Multilingual Attention Correlation (en <-> vi).
Streams `viwiki-*-page.sql.gz` (namespace 0 articles) and `viwiki-*-langlinks.sql.gz` (ll_lang='en')
to produce a clean TSV mapping file `(vi_page_title\ten_page_title)`.
"""

from __future__ import annotations

import argparse
import gzip
import logging
import re
from pathlib import Path
from typing import Dict, Iterable, Tuple

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("langlinks_parser")

# Matches tuples inside MediaWiki INSERT INTO `page` VALUES (page_id, page_namespace, 'page_title', ...);
PAGE_TUPLE_RE = re.compile(r"\((\d+),0,'((?:[^'\\]|\\.)*)',")
# Matches tuples inside MediaWiki INSERT INTO `langlinks` VALUES (ll_from, 'en', 'll_title');
LANGLINK_TUPLE_RE = re.compile(r"\((\d+),'en','((?:[^'\\]|\\.)*)'\)")


def unescape_mysql_str(s: str) -> str:
    return (
        s.replace("\\'", "'")
        .replace('\\"', '"')
        .replace("\\\\", "\\")
        .replace(" ", "_")
    )


def parse_vi_pages(page_sql_gz: Path) -> Dict[int, str]:
    id_to_vi: Dict[int, str] = {}
    with gzip.open(page_sql_gz, "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            if not line.startswith("INSERT INTO"):
                continue
            for m in PAGE_TUPLE_RE.finditer(line):
                id_to_vi[int(m.group(1))] = unescape_mysql_str(m.group(2))
    logger.info("Loaded %d Vietnamese main-namespace pages.", len(id_to_vi))
    return id_to_vi


def iter_en_langlinks(langlinks_sql_gz: Path) -> Iterable[Tuple[int, str]]:
    with gzip.open(langlinks_sql_gz, "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            if not line.startswith("INSERT INTO"):
                continue
            for m in LANGLINK_TUPLE_RE.finditer(line):
                en_title = unescape_mysql_str(m.group(2))
                if en_title:
                    yield int(m.group(1)), en_title


def main() -> int:
    p = argparse.ArgumentParser(description="Extract vi <-> en page title mapping from Wikimedia SQL dumps.")
    p.add_argument("--page-sql-gz", type=Path, required=True)
    p.add_argument("--langlinks-sql-gz", type=Path, required=True)
    p.add_argument("--out-tsv-gz", type=Path, default=Path("dim_page_lang_map.tsv.gz"))
    args = p.parse_args()

    id_to_vi = parse_vi_pages(args.page_sql_gz)
    count = 0
    with gzip.open(args.out_tsv_gz, "wt", encoding="utf-8") as out:
        out.write("vi_page_title\ten_page_title\n")
        for page_id, en_title in iter_en_langlinks(args.langlinks_sql_gz):
            vi_title = id_to_vi.get(page_id)
            if vi_title:
                out.write(f"{vi_title}\t{en_title}\n")
                count += 1

    logger.info("Wrote %d vi <-> en article pairs to %s", count, args.out_tsv_gz)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
