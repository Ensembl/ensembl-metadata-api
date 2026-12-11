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

"""Pydantic V2 species.json models, query-result transformation and serialization."""

import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from .common import DATASET_TYPES, SpeciesJSONBuilderBase, format_accession_path

# The version number is a float to allow for future minor versions (e.g., 2.1).
VERSION = 2.0


class SchemaModel(BaseModel):
    model_config = ConfigDict(extra='forbid')


class GenomeSequence(SchemaModel):
    suppressed: bool | None = None
    suppression_details: str | None = None
    files: dict[str, str]


class DatasetEntry(SchemaModel):
    partial_release: str | None = None
    integrated_release: list[str] | None = None
    suppressed: bool | None = None
    suppression_details: str | None = None
    files: dict[str, str]


DATED_DATASET_TYPES = frozenset(DATASET_TYPES)


class Genebuild(SchemaModel):
    genome_sequence: GenomeSequence | None = None
    genebuild: DatasetEntry | None = None
    homologies: dict[str, DatasetEntry] | None = None
    short_variants: dict[str, DatasetEntry] | None = None
    regulatory_features: dict[str, DatasetEntry] | None = None
    structural_variants: dict[str, DatasetEntry] | None = None


class AssemblyEntry(BaseModel):
    # Provider names are dynamic keys beside the assembly metadata in V2.
    model_config = ConfigDict(extra='allow')
    __pydantic_extra__: dict[str, dict[str, Genebuild]] = Field(init=False)
    name: str | None = None
    ucsc_name: str | None = None
    level: str | None = None
    strain: str | None = None
    strain_type: str | None = None
    biosample_id: str | None = None


class SpeciesEntry(SchemaModel):
    taxid: int
    species_taxonomy_id: int | None = None
    scientific_name: str
    common_name: str | None = None
    assemblies: dict[str, AssemblyEntry]

class SpeciesJSON(SchemaModel):
    """The V2 species.json structure, including its schema version."""
    last_updated: str
    # The version field is a float to allow for future minor versions (e.g., 2.1).
    version: float = VERSION
    species: dict[str, SpeciesEntry]

    def to_dict(self):
        return self.model_copy(update={'version': self.version}).model_dump(mode='json', exclude_none=True, exclude_unset=True)

    def to_json(self, indent=2):
        return to_json(self.to_dict(), indent=indent)

    def write_json(self, output_file, indent=2):
        Path(output_file).write_text(self.to_json(indent), encoding='utf-8')


class SpeciesJSONBuilder(SpeciesJSONBuilderBase):
    """Transform preloaded query results without accessing the database."""

    def build(self, genome_data):
        metadata = {'last_updated': datetime.now().isoformat(), 'species': {}}
        for data in genome_data.values():
            self._process_genome_data(data, metadata)
        return SpeciesJSON.model_validate(drop_none(metadata))

    def _process_genome_data(self, data, metadata_structure):
        """Process a single genome's data using preloaded information."""

        genome = data['genome']
        organism = genome.organism
        assembly = genome.assembly

        species_key = self._normalize_species_name(organism.scientific_name)

        if species_key not in metadata_structure["species"]:
            metadata_structure["species"][species_key] = {
                "taxid": organism.taxonomy_id,
                "species_taxonomy_id": organism.species_taxonomy_id,
                "scientific_name": organism.scientific_name,
                "common_name": organism.common_name,
                "assemblies": {}
            }

        assembly_key = assembly.accession

        if assembly_key not in metadata_structure["species"][species_key]["assemblies"]:
            metadata_structure["species"][species_key]["assemblies"][assembly_key] = {
                "name": getattr(assembly, 'name', None),
                "ucsc_name": getattr(assembly, 'ucsc_name', None),
                "level": getattr(assembly, 'level', None),
                "strain": organism.strain,
                "strain_type": organism.strain_type,
                "biosample_id": organism.biosample_id
            }

        assembly_data = metadata_structure["species"][species_key]["assemblies"][assembly_key]
        self._process_genome_datasets_bulk(data, assembly_data, assembly.level)

    def _process_genome_datasets_bulk(self, genome_data, assembly_data, assembly_level):
        """Process all datasets for a genome using preloaded data."""

        genome = genome_data['genome']
        datasets = genome_data['datasets']
        genebuild_metadata = genome_data['genebuild_metadata']

        if genebuild_metadata and genebuild_metadata.get('last_geneset_update'):
            genebuild_release_info = self._extract_genebuild_release_info(genebuild_metadata)
        else:
            genebuild_release_info = {"release": "unknown"}

        provider_datasets = defaultdict(lambda: defaultdict(list))
        assembly_dataset_info = None

        for dataset_info in datasets:
            dataset_type = dataset_info['dataset_type_name']
            provider_for_path = self._extract_provider_from_path(genebuild_metadata)

            if dataset_type == 'assembly':
                assembly_dataset_info = dataset_info
            else:
                if provider_for_path not in assembly_data:
                    assembly_data[provider_for_path] = {}

                release_key = genebuild_release_info["release"]
                assembly_data[provider_for_path].setdefault(release_key, {})

                provider_datasets[provider_for_path][release_key].append(dataset_info)

        # --- Assembly / genome files ---
        if assembly_dataset_info and genebuild_metadata:
            try:
                assembly_paths = self._get_unique_public_paths(genebuild_metadata, datasets, 'assembly')
                if assembly_paths:
                    file_paths = self._get_dataset_file_paths(
                        assembly_paths[0]["path"], 'assembly', assembly_level
                    )
                    provider = self._extract_provider_from_path(genebuild_metadata)
                    release_key = genebuild_release_info["release"]
                    provider_data = assembly_data.setdefault(provider, {})
                    release_data = provider_data.setdefault(release_key, {})
                    # genome_sequence carries no partial / integrated release info
                    release_data["genome_sequence"] = self._dataset_entry(genome, file_paths, None, 'assembly')
            except Exception as e:
                print(f"Error generating assembly paths for genome {genome.genome_uuid}: {e}")

        # --- All other dataset types ---
        for provider, releases in provider_datasets.items():
            for release_key, dataset_list in releases.items():
                release_data = assembly_data[provider][release_key]

                try:
                    if genebuild_metadata:
                        paths = self._get_unique_public_paths(genebuild_metadata, datasets)

                        for path_info in paths:
                            dataset_type = path_info["dataset_type"]

                            if dataset_type == 'assembly':
                                continue

                            if self._has_released_dataset_bulk(datasets, dataset_type):
                                file_paths = self._get_dataset_file_paths(
                                    path_info["path"], dataset_type
                                )
                                if dataset_type in DATED_DATASET_TYPES:
                                    # One sub-folder per partial release label, e.g. short_variants/2024_09_18/
                                    label = path_info["release_label"]
                                    release_data.setdefault(dataset_type, {})[label.replace('-', '_')] = (
                                        self._dataset_entry(
                                            genome, file_paths, genebuild_metadata, dataset_type, label
                                        )
                                    )
                                else:
                                    release_data[dataset_type] = self._dataset_entry(
                                        genome, file_paths, genebuild_metadata, dataset_type
                                    )

                except Exception as e:
                    error_msg = f"Error generating paths for genome {genome.genome_uuid}: {e}"
                    if "Required metadata fields are missing" in str(e):
                        error_msg += f" (Provider: {provider}, Release: {release_key})"
                    print(error_msg)

    def _dataset_entry(self, genome, file_paths, genebuild_metadata, dataset_type, partial_label=None):
        """Build an entry with release information before files.

        All datasets keep partial and integrated release fields at the same level as files.

        partial_label is the folder's label for homologies / short_variants (one folder per label).
        genebuild / genome_sequence have at most one partial release label, which is used when
        partial_label is not given. suppressed is True for 1 and None for 0; None values (including
        an empty integrated list and empty suppression_details) are omitted from the JSON by drop_none().
        """
        release_labels = (genebuild_metadata or {}).get('release_labels', {}).get(dataset_type, {})
        if partial_label is None:
            partial_labels = release_labels.get('partial') or []
            partial_label = partial_labels[0] if partial_labels else None
        release = {
            "partial_release": partial_label,
            "integrated_release": release_labels.get('integrated') or None,
        }
        return {
            **release,
            "suppressed": True if genome.suppressed else None,
            "suppression_details": genome.suppression_details,
            "files": file_paths,
        }


def drop_none(value):
    """Recursively remove dict keys whose value is None, so null fields are omitted from the JSON."""
    if isinstance(value, dict):
        return {k: drop_none(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [drop_none(v) for v in value]
    return value


def to_json(value, indent=2, _level=0):
    """Pretty-print like json.dumps(indent=...), but keep lists of plain values on one line,
    e.g. "integrated_release": ["2025-01", "2025-07"]."""
    pad = ' ' * indent * (_level + 1)
    end = ' ' * indent * _level
    if isinstance(value, dict):
        if not value:
            return '{}'
        items = [f'{pad}{json.dumps(str(k))}: {to_json(v, indent, _level + 1)}' for k, v in value.items()]
        return '{\n' + ',\n'.join(items) + '\n' + end + '}'
    if isinstance(value, (list, tuple)) and any(isinstance(v, (dict, list, tuple)) for v in value):
        items = [pad + to_json(v, indent, _level + 1) for v in value]
        return '[\n' + ',\n'.join(items) + '\n' + end + ']'
    return json.dumps(value, default=str)

# Compatibility names for existing imports. Version selection lives in the package registry.
SpeciesJSONV2 = SpeciesJSON
SpeciesJSONV2Builder = SpeciesJSONBuilder
