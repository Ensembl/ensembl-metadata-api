#!/usr/bin/env python3
# See the NOTICE file distributed with this work for additional information
# regarding copyright ownership.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
"""Copy current short- and structural-variant VCFs from mounted FTP storage.

Run plan to write a manifest on storage shared with the Slurm workers,
then submit to queue the transfers. Workers use rsync to copy the indexes
and VCF into <new-hippy-root>/<genome_uuid>/ under their FTP filenames.
"""

import argparse
import json
import logging
import os
import re
import shlex
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

LOGGER = logging.getLogger(__name__)
VARIANT_TYPES = ("short_variants", "structural_variants")


def current_datasets(metadata_uri: str):
    """Fetch current dataset links in newest published release order."""
    from ensembl.utils.database import DBConnection
    from sqlalchemy import select
    from sqlalchemy.engine import make_url

    from ensembl.production.metadata.api.models import (
        Assembly,
        Dataset,
        DatasetStatus,
        DatasetType,
        EnsemblRelease,
        Genome,
        GenomeDataset,
        ReleaseStatus,
    )

    url = make_url(metadata_uri)
    if url.get_backend_name() == "mysql":
        url = url.set(drivername="mysql+pymysql")
    query = (
        select(
            Genome.genome_uuid,
            Dataset.dataset_uuid,
            Dataset.name.label("dataset_name"),
            DatasetType.name.label("dataset_type"),
            Assembly.accession,
            Genome.annotation_source,
            Genome.genebuild_date,
            EnsemblRelease.label.label("release_label"),
        )
        .select_from(GenomeDataset)
        .join(Genome, GenomeDataset.genome_id == Genome.genome_id)
        .join(Dataset, GenomeDataset.dataset_id == Dataset.dataset_id)
        .join(DatasetType, Dataset.dataset_type_id == DatasetType.dataset_type_id)
        .join(Assembly, Genome.assembly_id == Assembly.assembly_id)
        .join(EnsemblRelease, GenomeDataset.release_id == EnsemblRelease.release_id)
        .where(
            DatasetType.name.in_(VARIANT_TYPES),
            Dataset.status == DatasetStatus.RELEASED,
            GenomeDataset.is_current.is_(True),
            EnsemblRelease.release_type == "partial",
            EnsemblRelease.status == ReleaseStatus.RELEASED,
        )
        .order_by(Genome.genome_uuid, Dataset.dataset_uuid, EnsemblRelease.release_id.desc())
    )
    with DBConnection(url, reflect=False).session_scope() as session:
        return session.execute(query).all()


def ftp_vcf(ftp_root: Path, dataset) -> Path:
    """Resolve the canonical filename in this dataset's FTP release directory."""
    from ensembl.production.metadata.api.factories.utils import format_accession_path

    for component in (
        dataset.genome_uuid,
        dataset.dataset_name,
        dataset.annotation_source,
        dataset.release_label,
    ):
        if not component or Path(component).name != component or component == "..":
            raise ValueError(f"Invalid FTP path component {component!r}")
    geneset_date = re.match(r"^\d{4}-\d{2}", str(dataset.genebuild_date))
    if not geneset_date or not dataset.accession:
        raise ValueError("Missing or invalid genome accession or genebuild date")
    return (
        ftp_root
        / format_accession_path(dataset.accession)
        / dataset.annotation_source.lower()
        / geneset_date.group().replace("-", "_")
        / "variation"
        / dataset.release_label.replace("-", "_")
        / f"{dataset.dataset_type}-{dataset.dataset_name}.vcf.gz"
    )


def plan(args: argparse.Namespace) -> int:
    """Write a transfer manifest and report missing or ambiguous datasets."""
    ftp_root = args.ftp_root.resolve(strict=True)
    new_hippy_root = args.new_hippy_root.resolve()
    if not ftp_root.is_dir() or new_hippy_root.is_relative_to(ftp_root):
        raise ValueError("Use a mounted FTP directory and a destination outside the FTP tree")

    candidates = defaultdict(list)
    for dataset in current_datasets(args.metadata_uri):
        candidates[dataset.genome_uuid, dataset.dataset_uuid].append(dataset)

    destinations = defaultdict(list)
    for (genome_uuid, dataset_uuid), releases in candidates.items():
        dataset = releases[0]
        filename = f"{dataset.dataset_type}-{dataset.dataset_name}.vcf.gz"
        destinations[genome_uuid, filename].append((dataset_uuid, releases))

    genomes = defaultdict(list)
    file_count = 0
    failed = False
    for (genome_uuid, filename), datasets in destinations.items():
        if len(datasets) > 1:
            ids = ", ".join(dataset_uuid for dataset_uuid, _ in datasets)
            LOGGER.error("%s/%s is shared by current datasets %s", genome_uuid, filename, ids)
            failed = True
            continue
        dataset_uuid, releases = datasets[0]
        try:
            paths = [ftp_vcf(ftp_root, dataset) for dataset in releases]
            vcf = next((path for path in paths if path.is_file()), None)
            if vcf is None:
                raise FileNotFoundError("FTP VCF missing at " + ", ".join(map(str, paths)))
            indexes = [vcf.with_name(vcf.name + suffix) for suffix in (".csi", ".tbi")]
            files = [str(index) for index in indexes if index.is_file()]
        except (OSError, ValueError) as error:
            LOGGER.error("%s, dataset %s: %s", genome_uuid, dataset_uuid, error)
            failed = True
            continue
        if not files:
            LOGGER.warning("No CSI or TBI index for %s", vcf)
            failed = True
        files.append(str(vcf))
        genomes[genome_uuid].append(files)
        file_count += len(files)

    with args.manifest.open("x", encoding="utf-8") as handle:
        json.dump({"new_hippy_root": str(new_hippy_root), "genomes": genomes}, handle, indent=2)
        handle.write("\n")
    LOGGER.info("Planned %s files for %s genomes in %s", file_count, len(genomes), args.manifest)
    return int(failed)


def read_manifest(path: Path) -> dict:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def submit(args: argparse.Namespace) -> int:
    """Submit one Slurm array task per genome in the saved manifest."""
    manifest_path = args.manifest.resolve(strict=True)
    genome_count = len(read_manifest(manifest_path)["genomes"])
    if not genome_count:
        LOGGER.info("No transfers in %s", manifest_path)
        return 0
    command = shlex.join(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "worker",
            "--manifest",
            str(manifest_path),
            "--tasks",
            str(genome_count),
        ]
    )
    sbatch = [
        "sbatch",
        "--parsable",
        "--job-name=hippy-variants",
        f"--partition={args.partition}",
        "--cpus-per-task=1",
        f"--mem={args.mem}",
        f"--array=0-{genome_count - 1}",
        f"--output={manifest_path.parent / 'hippy-variants-%A_%a.log'}",
    ]
    if args.time:
        sbatch.append(f"--time={args.time}")
    worker_env = os.environ.copy()
    worker_env.pop("METADATA_URI", None)
    subprocess.run([*sbatch, "--wrap", command], check=True, env=worker_env)
    return 0


def worker(args: argparse.Namespace) -> int:
    """Copy one array task's share of genomes with restartable rsync."""
    task_id = int(os.environ.get("SLURM_ARRAY_TASK_ID", "0"))
    if not 0 <= task_id < args.tasks:
        raise ValueError(f"Invalid Slurm array task index {task_id} for {args.tasks} tasks")
    manifest = read_manifest(args.manifest)
    root = Path(manifest["new_hippy_root"])
    genomes = list(manifest["genomes"].items())[task_id :: args.tasks]
    failed = False
    for genome_uuid, datasets in genomes:
        destination = root / genome_uuid
        LOGGER.info("Copying %s dataset(s) for %s", len(datasets), genome_uuid)
        try:
            destination.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            LOGGER.error("%s: %s", genome_uuid, error)
            failed = True
            continue
        for files in datasets:
            try:
                # Finish the indexes before publishing the VCF.
                for sources in (files[:-1], files[-1:]):
                    if sources:
                        subprocess.run(
                            [
                                "rsync",
                                "--times",
                                "--copy-links",
                                "--no-whole-file",
                                "--partial-dir=.hippy-rsync-partial",
                                "--info=name1,progress2",
                                "--outbuf=L",
                                "--",
                                *sources,
                                str(destination) + "/",
                            ],
                            check=True,
                        )
            except (OSError, subprocess.CalledProcessError) as error:
                LOGGER.error("%s, %s: %s", genome_uuid, Path(files[-1]).name, error)
                failed = True
    return int(failed)


def positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    planner = subparsers.add_parser("plan", help="Find the FTP files and write a transfer manifest.")
    planner.set_defaults(handler=plan)
    planner.add_argument("--metadata-uri", default=os.environ.get("METADATA_URI"))
    planner.add_argument("--ftp-root", type=Path, required=True, help="Mounted FTP root.")
    planner.add_argument("--new-hippy-root", type=Path, required=True)

    scheduler = subparsers.add_parser("submit", help="Queue the manifest as a Slurm job array.")
    scheduler.set_defaults(handler=submit)
    scheduler.add_argument("--partition", default="datamover")
    scheduler.add_argument("--mem", default="4G", help="Slurm memory per worker (default: 4G).")
    scheduler.add_argument("--time", help="Slurm time limit per array task.")

    runner = subparsers.add_parser("worker", help="Process an array task.")
    runner.set_defaults(handler=worker)
    runner.add_argument("--tasks", type=positive_int, default=1)

    for subparser in (planner, scheduler, runner):
        subparser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "plan" and not args.metadata_uri:
        parser.error("plan requires --metadata-uri or METADATA_URI")
    try:
        return args.handler(args)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        LOGGER.error("%s", error)
        return 1


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    raise SystemExit(main())
