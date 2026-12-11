# See the NOTICE file distributed with this work for additional information
#   regarding copyright ownership.
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#       http://www.apache.org/licenses/LICENSE-2.0
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.

"""Shared FTP path and metadata helpers, independent of a species.json layout."""

import re

from ensembl.production.metadata.api.exceptions import TypeNotFoundException
from ensembl.production.metadata.api.models.release import ReleaseStatus


# Date-keyed datasets. Fill in regulation/SV paths once their FTP names are agreed.
DATASET_TYPES = {
    'homologies': {
        'directory': 'homology', 'release_key': 'homology_release',
        'files': ('homology.tsv.gz',),
    },
    'short_variants': {
        'directory': 'variation', 'release_key': 'variation_release',
        'files': ('variation.vcf.gz',),
    },
    'regulatory_features': {'directory': None, 'release_key': None, 'files': ()},
    'structural_variants': {'directory': None, 'release_key': None, 'files': ()},
}


def format_accession_path(accession):
    """
    Convert an assembly accession to its FTP directory path format.

    E.g. GCA_000001405.29 -> GCA/000/001/405/29

    The numeric portion (zero-padded to 9 digits) is split into three 3-digit
    chunks, and the version suffix becomes the final path component.
    """
    match = re.match(r'^(GC[AF])_(\d+)\.(\d+)$', accession)
    if not match:
        raise ValueError(f"Invalid accession format: {accession}")
    prefix = match.group(1)
    digits = match.group(2).zfill(9)  # ensure 9 digits for the 3-chunk split
    version = match.group(3)
    chunks = [digits[i:i + 3] for i in range(0, len(digits), 3)]
    return f"{prefix}/{'/'.join(chunks)}/{version}"



class SpeciesJSONBuilderBase:
    """Common helpers for independent version-specific builders."""

    def _get_unique_public_paths(self, genebuild_metadata, datasets, dataset_type='all'):
        """Keep each dataset type/path pair once, preserving release order."""
        seen = set()
        paths = []
        for path_info in self._get_public_paths_bulk(genebuild_metadata, datasets, dataset_type):
            key = (path_info['dataset_type'], path_info['path'])
            if key not in seen:
                seen.add(key)
                paths.append(path_info)
        return paths

    def _get_public_paths_bulk(self, genebuild_metadata, datasets, dataset_type='all'):
        """
        Generate public FTP paths using preloaded metadata.

        New structure:
            {accession_path}/{annotation_source}/{geneset_date}/geneset/
            {accession_path}/{annotation_source}/{geneset_date}/genome/
            {accession_path}/{annotation_source}/{geneset_date}/homology/{partial_release}/
            {accession_path}/{annotation_source}/{geneset_date}/variation/{partial_release}/

        homologies and short_variants get one path per partial release label; those entries also
        carry "release_label".
        """
        if not genebuild_metadata:
            return []

        accession = genebuild_metadata['accession']
        genebuild_source_name = genebuild_metadata['genebuild_source_name']
        last_geneset_update = genebuild_metadata['last_geneset_update']
        # Prefer per-type release metadata; retain legacy input keys for V1 callers.
        release_labels = genebuild_metadata.get('release_labels') or {}
        releases_by_type = {
            name: (genebuild_metadata.get(config['release_key'])
                   or release_labels.get(name, {}).get('partial') or [])
            for name, config in DATASET_TYPES.items()
        }

        # Validate required fields
        missing_fields = []
        if not accession:
            missing_fields.append("assembly.accession")
        if not genebuild_source_name:
            missing_fields.append("genebuild.annotation_source")
        if not last_geneset_update:
            missing_fields.append("genebuild.last_geneset_update")
        if missing_fields:
            raise ValueError(
                f"Required metadata fields are missing: {', '.join(missing_fields)}. "
                "Please check the database entries."
            )

        # Normalise geneset date to YYYY_MM
        match = re.match(r'^(\d{4}-\d{2})', last_geneset_update)
        if not match:
            raise ValueError(f"Invalid last_geneset_update format: {last_geneset_update}")
        geneset_date = match.group(1).replace('-', '_')

        # Collect the dataset types actually present for this genome
        unique_dataset_types = list(dict.fromkeys(d["dataset_type_name"] for d in datasets))

        unique_dataset_types = [
            name for name in unique_dataset_types
            if name not in DATASET_TYPES or releases_by_type[name]
        ]

        # Build paths
        accession_path = format_accession_path(accession)
        genebuild_source_name = genebuild_source_name.lower()
        common_path = f"{accession_path}/{genebuild_source_name}/{geneset_date}"

        path_templates = {
            'genebuild': [{"path": f"{common_path}/geneset"}],
            'assembly': [{"path": f"{common_path}/genome"}],
        }
        for name, config in DATASET_TYPES.items():
            directory = config['directory']
            if directory is None:
                continue
            path_templates[name] = [
                {"release_label": label,
                 "path": f"{common_path}/{directory}/{label.replace('-', '_')}"}
                for label in releases_by_type[name]
            ]

        if dataset_type not in unique_dataset_types and dataset_type != 'all':
            raise TypeNotFoundException(f"Dataset Type : {dataset_type} not found in metadata.")

        paths = []
        if dataset_type == 'all':
            for t in unique_dataset_types:
                for template in path_templates.get(t, []):
                    paths.append({"dataset_type": t, **template})
        elif dataset_type in path_templates:
            for template in path_templates[dataset_type]:
                paths.append({"dataset_type": dataset_type, **template})
        else:
            raise TypeNotFoundException(f"Dataset Type : {dataset_type} has no associated path.")

        return paths

    def _get_dataset_file_paths(self, base_path, dataset_type, assembly_level=None, *_, **__):
        """
        Return a filename-to-path mapping for a dataset type under base_path.

        Index files (.fai, .gzi, .csi) and checksum files (md5sum.txt) are
        intentionally excluded.
        """

        if dataset_type == 'genebuild':
            # geneset/ directory
            filenames = [
                "cdna.fa.bgz",
                "genes.embl.gz",
                "genes.gff3.bgz",
                "genes.gff3.gz",
                "genes.gtf.bgz",
                "genes.gtf.gz",
                # The following are not alwalys present so we can't automatically generate them. No good solution for now.
                # "genes-including_alt.embl.gz",
                # "genes-including_alt.gff3.bgz",
                # "genes-including_alt.gff3.gz",
                # "genes-including_alt.gtf.bgz",
                # "genes-including_alt.gtf.gz", #
                "pep.fa.bgz",
                "xref.tsv.gz",
            ]
            return {f: f"{base_path}/{f}" for f in filenames}

        elif dataset_type == 'assembly':
            # genome/ directory
            filenames = [
                "hardmasked.fa.bgz",
                "softmasked.fa.bgz",
                "unmasked.fa.bgz",
            ]
            # chromosomes.tsv.gz only exists when assembly.level is "chromosome" or "complete genome"
            if assembly_level and assembly_level.lower() in ("chromosome", "complete genome"):
                filenames.insert(0, "chromosomes.tsv.gz")
            return {f: f"{base_path}/{f}" for f in filenames}

        filenames = DATASET_TYPES.get(dataset_type, {}).get('files', ())
        return {filename: f"{base_path}/{filename}" for filename in filenames}

    def _normalize_species_name(self, scientific_name):
        """Normalise species name for use as a JSON key."""
        scientific_name = re.sub(r'[^a-zA-Z0-9]+', ' ', scientific_name)
        scientific_name = scientific_name.replace(' ', '_')
        scientific_name = re.sub(r'^_+|_+$', '', scientific_name)
        return scientific_name

    def _extract_provider_from_path(self, genebuild_metadata):
        """Return the annotation source component used as the provider key."""
        if not genebuild_metadata or not genebuild_metadata.get('genebuild_source_name'):
            return 'unknown'
        return genebuild_metadata['genebuild_source_name'].lower()

    def _extract_genebuild_release_info(self, genebuild_metadata):
        """Extract the YYYY_MM geneset date for use as the release key in the JSON."""
        release_info = {"release": "unknown"}
        if genebuild_metadata and genebuild_metadata.get('last_geneset_update'):
            match = re.match(r'^(\d{4}-\d{2})', genebuild_metadata['last_geneset_update'])
            if match:
                release_info["release"] = match.group(1).replace('-', '_')
        return release_info

    def _extract_release_info_from_ensembl_release(self, genome):
        """Extract release information from ensembl_release table (retained for reference)."""
        release_info = {"release": "unknown"}
        for genome_release in genome.genome_releases:
            if genome_release.ensembl_release and genome_release.ensembl_release.status == ReleaseStatus.RELEASED:
                ensembl_release = genome_release.ensembl_release
                if hasattr(ensembl_release, 'version'):
                    release_info["release"] = str(ensembl_release.version)
                elif hasattr(ensembl_release, 'release_number'):
                    release_info["release"] = str(ensembl_release.release_number)
                elif hasattr(ensembl_release, 'name'):
                    release_info["release"] = ensembl_release.name
                break
        return release_info

    def _has_released_dataset_bulk(self, datasets, dataset_type):
        """Check if a released dataset of the given type exists in the preloaded data."""
        return any(d['dataset_type_name'] == dataset_type for d in datasets)
