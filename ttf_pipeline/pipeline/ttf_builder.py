from pathlib import Path
from typing import Dict

import pandas as pd
from packaging.utils import canonicalize_name
from tqdm import tqdm

from ttf_pipeline.config import TTF_DATASET_PARQUET_PATH
from ttf_pipeline.parsers.osv_parser import OSV_COLUMNS
from ttf_pipeline.parsers.version_matcher import select_best_fixed_version
from ttf_pipeline.utils.logging_utils import setup_logger

logger = setup_logger("ttf_builder")


def build_ttf_dataset(
    osv_df: pd.DataFrame,
    pypi_releases_cache: Dict[str, Dict[str, str]],
    output_path: Path = TTF_DATASET_PARQUET_PATH,
) -> pd.DataFrame:
    if osv_df.empty:
        osv_df = osv_df.reindex(columns=OSV_COLUMNS)
    normalized_cache = {}
    for package, releases in pypi_releases_cache.items():
        normalized_cache.setdefault(canonicalize_name(package.strip()), {}).update(releases)
    matched_versions = []
    fixed_release_dates = []

    for _, row in tqdm(osv_df.iterrows(), total=len(osv_df), desc="Calculating TTF"):
        pkg = canonicalize_name(str(row["package_name"]).strip())
        fixed_vers = row.get("fixed_versions", [])
        if isinstance(fixed_vers, str):
            fixed_vers = [fixed_vers]
        else:
            try:
                fixed_vers = list(fixed_vers)
            except TypeError:
                fixed_vers = []

        pkg_releases = normalized_cache.get(pkg, {})

        best_ver, best_date = select_best_fixed_version(fixed_vers, pkg_releases)
        matched_versions.append(best_ver)
        fixed_release_dates.append(best_date)

    df = osv_df.copy()
    df["matched_fixed_version"] = matched_versions
    df["fixed_release_datetime"] = pd.to_datetime(fixed_release_dates, format="mixed", errors="coerce", utc=True)
    df["published_at"] = pd.to_datetime(df["published_at"], format="mixed", errors="coerce", utc=True)
    df["modified_at"] = pd.to_datetime(df["modified_at"], format="mixed", errors="coerce", utc=True)

    time_diff = (df["fixed_release_datetime"] - df["published_at"]).dt.total_seconds()
    df["ttf_days"] = time_diff / 86400.0
    df["fixed_before_published"] = df["ttf_days"] < 0

    columns_order = [
        "vuln_id",
        "package_name",
        "published_at",
        "modified_at",
        "cwes",
        "cvss_score",
        "cvss_vector",
        "fixed_versions",
        "matched_fixed_version",
        "fixed_release_datetime",
        "ttf_days",
        "fixed_before_published",
    ]
    existing_cols = [c for c in columns_order if c in df.columns]
    df = df[existing_cols]

    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, index=False)
    csv_path = output_path.with_suffix(".csv")
    df.to_csv(csv_path, index=False)

    total = len(df)
    matched = df["matched_fixed_version"].notna().sum()
    logger.info("Saved TTF dataset to %s (%d records, %d matched fixes)", output_path, total, matched)
    return df
