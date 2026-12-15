#!/usr/bin/env python3
# See the NOTICE file distributed with this work for additional information
# regarding copyright ownership.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
"""Copy Hippy short-variant VCFs and their indexes to FTP-style names.

Use --hippy-root for the directory containing the genome UUID directories.
The default dry run writes one CSV row per genome/dataset pair to stdout.
Use --execute to copy files for genomes with a single current dataset.
The file_exists column checks for the original VCF in the genome directory.
The rename_done column confirms the renamed VCF and any available indexes
match their originals. Existing copies can be reused on retry.
"""

import argparse
import csv
import filecmp
import logging
import shutil
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from ensembl.utils.database import DBConnection
from sqlalchemy import func, select
from sqlalchemy.engine import make_url

from ensembl.production.metadata.api.models import Dataset, DatasetType, Genome, GenomeDataset

LOGGER = logging.getLogger(__name__)
OLD_FILENAME = "variation.vcf.gz"
DATASET_TYPE = "short_variants"


@dataclass(frozen=True)
class VariationDataset:
    genome_uuid: str
    dataset_uuid: str
    dataset_name: str
    is_current: bool


def fetch_variation_datasets(metadata_uri: str) -> list[VariationDataset]:
    """Return one row per genome/dataset pair, including historical datasets."""
    query = (
        select(
            Genome.genome_uuid,
            Dataset.dataset_uuid,
            Dataset.name,
            func.max(GenomeDataset.is_current),
        )
        .select_from(GenomeDataset)
        .join(Genome, GenomeDataset.genome_id == Genome.genome_id)
        .join(Dataset, GenomeDataset.dataset_id == Dataset.dataset_id)
        .join(DatasetType, Dataset.dataset_type_id == DatasetType.dataset_type_id)
        .where(DatasetType.name == DATASET_TYPE)
        .group_by(Genome.genome_uuid, Dataset.dataset_uuid, Dataset.name)
        .order_by(Genome.genome_uuid, Dataset.dataset_uuid)
    )

    metadata_url = make_url(metadata_uri)
    if metadata_url.get_backend_name() == "mysql":
        metadata_url = metadata_url.set(drivername="mysql+pymysql")

    with DBConnection(metadata_url).session_scope() as session:
        return [
            VariationDataset(genome_uuid, dataset_uuid, name, bool(is_current))
            for genome_uuid, dataset_uuid, name, is_current in session.execute(query)
        ]


def copy_dataset(source: Path, dataset_name: str, execute: bool) -> bool:
    """Check or create the renamed VCF and any available CSI and TBI indexes."""
    if not dataset_name or Path(dataset_name).name != dataset_name:
        raise ValueError(f"Invalid dataset name: {dataset_name!r}")

    new_filename = f"{DATASET_TYPE}-{dataset_name}.vcf.gz"
    pending = []
    # Publish the VCF after its indexes are in place.
    for suffix in (".csi", ".tbi", ""):
        original = source.with_name(OLD_FILENAME + suffix)
        if suffix and not original.is_file():
            continue
        destination = source.with_name(new_filename + suffix)
        if destination.is_symlink() or destination.exists():
            if destination.is_symlink() or not destination.is_file():
                raise FileExistsError(f"Invalid copy destination: {destination}")
            if not filecmp.cmp(original, destination, shallow=False):
                raise FileExistsError(f"Destination differs from the original: {destination}")
        else:
            pending.append((original, destination))

    if not pending:
        return True
    if not execute:
        return False

    with TemporaryDirectory(prefix=".copy_rename_hippy-", dir=source.parent) as temp_dir:
        staged = Path(temp_dir) / "copy"
        for original, destination in pending:
            shutil.copy2(original, staged)
            # Link the completed copy into place without overwriting a destination.
            destination.hardlink_to(staged)
            staged.unlink()
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metadata-uri", required=True, help="Metadata database URI.")
    parser.add_argument(
        "--hippy-root", required=True, type=Path, help="Root containing genome UUID directories."
    )
    parser.add_argument("--execute", action="store_true", help="Copy the files (default: dry run).")
    args = parser.parse_args()

    if not args.hippy_root.is_dir():
        parser.error(f"Hippy root is not a directory: {args.hippy_root}")

    datasets = fetch_variation_datasets(args.metadata_uri)
    current_counts = Counter(dataset.genome_uuid for dataset in datasets if dataset.is_current)
    report = csv.writer(sys.stdout, lineterminator="\n")
    report.writerow(("genome_uuid", "dataset_uuid", "is_current", "file_exists", "rename_done"))
    failed = False
    for dataset in datasets:
        file_exists = rename_done = False
        try:
            genome_uuid = dataset.genome_uuid
            if not genome_uuid or Path(genome_uuid).name != genome_uuid or genome_uuid == "..":
                raise ValueError(f"Invalid genome UUID directory: {genome_uuid!r}")
            source = args.hippy_root / genome_uuid / OLD_FILENAME
            file_exists = source.is_file()
            if file_exists and dataset.is_current:
                if current_counts[genome_uuid] > 1:
                    raise ValueError("The original VCF is shared by multiple current dataset candidates")
                rename_done = copy_dataset(source, dataset.dataset_name, args.execute)
        except (OSError, ValueError) as error:
            LOGGER.error("Genome %s, dataset %s: %s", dataset.genome_uuid, dataset.dataset_uuid, error)
            failed = True
        report.writerow(
            (
                dataset.genome_uuid,
                dataset.dataset_uuid,
                str(dataset.is_current).lower(),
                str(file_exists).lower(),
                str(rename_done).lower(),
            )
        )
    return int(failed)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    raise SystemExit(main())
