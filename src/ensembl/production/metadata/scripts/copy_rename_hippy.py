#!/usr/bin/env python3
# See the NOTICE file distributed with this work for additional information
# regarding copyright ownership.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
"""Copy Hippy short-variant VCFs and their indexes to FTP-style names.

Use --hippy-root for the directory containing the genome UUID directories.
The default dry run writes one CSV row per genome/dataset pair to stdout
and a summary to stderr.
Use --execute to copy files. When multiple datasets are current, the legacy
VCF belongs to the dataset whose FTP-style VCF is missing. If all are
present, a unique byte-for-byte match identifies the existing copy.
Copy progress is written to stderr during execution.
The file_exists column checks for the original VCF in the genome directory.
The rename_done column confirms the renamed VCF and any available indexes
match their originals. Existing copies can be reused on retry.
"""

import argparse
import csv
import filecmp
import logging
import os
import shutil
import sys
from collections import Counter
from dataclasses import dataclass
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from ensembl.utils.database import DBConnection
from sqlalchemy import func, select
from sqlalchemy.engine import make_url

from ensembl.production.metadata.api.models import Dataset, DatasetType, Genome, GenomeDataset

LOGGER = logging.getLogger(__name__)
OLD_FILENAME = "variation.vcf.gz"
DATASET_TYPE = "short_variants"
VCF_SUFFIXES = (".csi", ".tbi", "")
COPY_CHUNK_SIZE = 8 * 1024 * 1024
COPY_PROGRESS_INTERVAL = 5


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


def renamed_vcf(source: Path, dataset_name: str) -> Path:
    """Build the FTP-style path alongside the legacy VCF."""
    if not dataset_name or Path(dataset_name).name != dataset_name:
        raise ValueError(f"Invalid dataset name: {dataset_name!r}")
    return source.with_name(f"{DATASET_TYPE}-{dataset_name}.vcf.gz")


def select_legacy_dataset(source: Path, datasets: list[VariationDataset]) -> tuple[str, Path]:
    """Identify the current dataset represented by the legacy VCF."""
    destinations = {renamed_vcf(source, dataset.dataset_name): dataset.dataset_uuid for dataset in datasets}
    if len(destinations) != len(datasets):
        raise ValueError("Multiple current datasets have the same FTP-style VCF name")
    if len(destinations) == 1:
        destination, dataset_uuid = next(iter(destinations.items()))
        return dataset_uuid, destination

    missing = []
    for destination in destinations:
        if destination.is_symlink() or (destination.exists() and not destination.is_file()):
            raise FileExistsError(f"Invalid copy destination: {destination}")
        if not destination.is_file():
            missing.append(destination)

    if len(missing) == 1:
        return destinations[missing[0]], missing[0]
    if missing:
        names = ", ".join(destination.name for destination in missing)
        raise ValueError(f"Multiple current datasets are missing FTP-style VCFs: {names}")

    # Once every destination exists, identify the previous copy by its contents.
    matches = [destination for destination in destinations if filecmp.cmp(source, destination, shallow=False)]
    if len(matches) == 1:
        return destinations[matches[0]], matches[0]
    raise ValueError("Expected exactly one FTP-style VCF matching the legacy VCF")


def plan_copies(source: Path, renamed: Path) -> list[tuple[Path, Path]]:
    """Check existing copies and return the files that still need copying."""
    pending = []
    # Publish the VCF after its indexes are in place.
    for suffix in VCF_SUFFIXES:
        original = source.with_name(OLD_FILENAME + suffix)
        if suffix and not original.is_file():
            continue
        destination = renamed.with_name(renamed.name + suffix)
        if destination.is_symlink() or destination.exists():
            if destination.is_symlink() or not destination.is_file():
                raise FileExistsError(f"Invalid copy destination: {destination}")
            if not filecmp.cmp(original, destination, shallow=False):
                raise FileExistsError(f"Destination differs from the original: {destination}")
        else:
            pending.append((original, destination))

    return pending


def copy_files(directory: Path, pending: list[tuple[Path, Path]]) -> None:
    """Copy the pending files into place without overwriting existing files."""
    with TemporaryDirectory(prefix=".copy_rename_hippy-", dir=directory) as temp_dir:
        staged = Path(temp_dir) / "copy"
        for original, destination in pending:
            LOGGER.info("Copying %s", destination)
            copied_bytes = 0
            next_update = monotonic() + COPY_PROGRESS_INTERVAL
            with original.open("rb") as source_file, staged.open("wb") as staged_file:
                total_bytes = os.fstat(source_file.fileno()).st_size
                while chunk := source_file.read(COPY_CHUNK_SIZE):
                    staged_file.write(chunk)
                    copied_bytes += len(chunk)
                    now = monotonic()
                    if now >= next_update:
                        LOGGER.info(
                            "Copying %s (%s / %s bytes)", destination, f"{copied_bytes:,}", f"{total_bytes:,}"
                        )
                        next_update = now + COPY_PROGRESS_INTERVAL
            shutil.copystat(original, staged)
            # Link the completed copy into place without overwriting a destination.
            destination.hardlink_to(staged)
            staged.unlink()
            LOGGER.info("Copied %s (%s bytes)", destination, f"{copied_bytes:,}")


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
    report = csv.writer(sys.stdout, lineterminator="\n")
    report.writerow(("genome_uuid", "dataset_uuid", "is_current", "file_exists", "rename_done"))
    dataset_counts = Counter()
    files_to_copy = files_already_named = 0
    failed = False
    for genome_uuid, genome_datasets in groupby(datasets, key=lambda dataset: dataset.genome_uuid):
        genome_datasets = list(genome_datasets)
        current_datasets = [dataset for dataset in genome_datasets if dataset.is_current]
        file_exists = False
        source = None
        legacy_dataset_uuid = None
        copied_dataset_uuid = None
        try:
            if not genome_uuid or Path(genome_uuid).name != genome_uuid or genome_uuid == "..":
                raise ValueError(f"Invalid genome UUID directory: {genome_uuid!r}")
            source = args.hippy_root / genome_uuid / OLD_FILENAME
            file_exists = source.is_file()
            if file_exists and current_datasets:
                legacy_dataset_uuid, destination = select_legacy_dataset(source, current_datasets)
                pending = plan_copies(source, destination)
                if args.execute and pending:
                    copy_files(source.parent, pending)
                files_to_copy += len(pending)
                if args.execute or not pending:
                    copied_dataset_uuid = legacy_dataset_uuid
        except (OSError, ValueError) as error:
            LOGGER.error("Genome %s: %s", genome_uuid, error)
            failed = True
        named_files = set()
        for dataset in genome_datasets:
            if not args.execute and source is not None:
                try:
                    named_vcf = renamed_vcf(source, dataset.dataset_name)
                    for suffix in VCF_SUFFIXES:
                        path = named_vcf.with_name(named_vcf.name + suffix)
                        if path.is_file() and not path.is_symlink():
                            named_files.add(path)
                    has_vcf = named_vcf in named_files or dataset.dataset_uuid == legacy_dataset_uuid
                    dataset_counts[dataset.is_current, has_vcf] += 1
                except (OSError, ValueError) as error:
                    LOGGER.error("Genome %s, dataset %s: %s", genome_uuid, dataset.dataset_uuid, error)
                    failed = True
            report.writerow(
                (
                    genome_uuid,
                    dataset.dataset_uuid,
                    str(dataset.is_current).lower(),
                    str(file_exists).lower(),
                    str(dataset.dataset_uuid == copied_dataset_uuid).lower(),
                )
            )
        files_already_named += len(named_files)
    if not args.execute:
        summary = (
            ("Current datasets with a VCF", dataset_counts[True, True]),
            ("Current datasets without a VCF", dataset_counts[True, False]),
            ("Non-current datasets with a VCF", dataset_counts[False, True]),
            ("Non-current datasets without a VCF", dataset_counts[False, False]),
            ("Files to copy and rename", files_to_copy),
            ("Files already using FTP names", files_already_named),
        )
        print("\nDry-run summary", file=sys.stderr)
        for label, count in summary:
            print(f"  {label:<35}{count:>10,}", file=sys.stderr)
    return int(failed)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    raise SystemExit(main())
