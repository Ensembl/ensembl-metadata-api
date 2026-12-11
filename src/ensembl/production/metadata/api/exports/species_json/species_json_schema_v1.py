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

"""Pydantic schema and rendering for the species.json layout on main (V1)."""

import json
from datetime import datetime
from pathlib import Path
from collections import defaultdict

from pydantic import BaseModel, ConfigDict

from .common import SpeciesJSONBuilderBase

# The version number is a float to allow for future minor versions (e.g., 1.1).
VERSION = 1.0

class SchemaModel(BaseModel):
    model_config = ConfigDict(extra='forbid')


class DatasetEntry(SchemaModel):
    files: dict[str, dict[str, str]]


class Genebuild(SchemaModel):
    release: str
    paths: dict[str, DatasetEntry]


class AssemblyEntry(SchemaModel):
    name: str | None = None
    level: str | None = None
    genebuild_providers: dict[str, dict[str, Genebuild]]
    assembly: DatasetEntry | None = None


class SpeciesEntry(SchemaModel):
    taxid: int
    species_taxonomy_id: int | None = None
    scientific_name: str
    common_name: str | None = None
    strain: str | None = None
    strain_type: str | None = None
    biosample_id: str | None = None
    assemblies: dict[str, AssemblyEntry]


class SpeciesJSON(SchemaModel):
    last_updated: str
    # The version field is a float to allow for future minor versions (e.g., 1.2).
    version: float = VERSION
    species: dict[str, SpeciesEntry]

    def to_dict(self):
        return self.model_copy(update={'version': self.version}).model_dump(mode='json', exclude_unset=True)

    def to_json(self, indent=2):
        return json.dumps(self.to_dict(), indent=indent)

    def write_json(self, output_file, indent=2):
        Path(output_file).write_text(self.to_json(indent), encoding='utf-8')


class SpeciesJSONBuilder(SpeciesJSONBuilderBase):
    """Render the main-branch layout from the shared query results."""

    def build(self, genome_data):
        metadata = {'last_updated': datetime.now().isoformat(), 'species': {}}
        for data in genome_data.values():
            self._process_genome_data(data, metadata)
        return SpeciesJSON.model_validate(metadata)

    def _get_public_paths_bulk(self, genebuild_metadata, datasets, dataset_type='all'):
        # V1 has one path per type; use the newest partial label, as on main.
        paths = super()._get_public_paths_bulk(genebuild_metadata, datasets, dataset_type)
        by_type = {}
        for path in paths:
            by_type[path['dataset_type']] = {
                'dataset_type': path['dataset_type'], 'path': path['path']
            }
        return list(by_type.values())

    def _get_dataset_file_paths(self, base_path, dataset_type, assembly_level=None, *args, **kwargs):
        categories = {
            'genebuild': 'annotations', 'assembly': 'genome_sequences',
            'homologies': 'homology_data', 'short_variants': 'variation_data',
        }
        files = super()._get_dataset_file_paths(base_path, dataset_type, assembly_level)
        return {categories[dataset_type]: files} if dataset_type in categories else {}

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
                "strain": organism.strain,
                "strain_type": organism.strain_type,
                "biosample_id": organism.biosample_id,
                "assemblies": {}
            }

        assembly_key = assembly.accession

        if assembly_key not in metadata_structure["species"][species_key]["assemblies"]:
            metadata_structure["species"][species_key]["assemblies"][assembly_key] = {
                "name": getattr(assembly, 'name', None),
                "level": getattr(assembly, 'level', None),
                "genebuild_providers": {},
                "assembly": None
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
        seen_homology_paths = set()

        for dataset_info in datasets:
            dataset_type = dataset_info['dataset_type_name']
            provider_for_path = self._extract_provider_from_path(genebuild_metadata)

            if dataset_type == 'assembly':
                assembly_dataset_info = dataset_info
            else:
                if provider_for_path not in assembly_data["genebuild_providers"]:
                    assembly_data["genebuild_providers"][provider_for_path] = {}

                release_key = genebuild_release_info["release"]
                if release_key not in assembly_data["genebuild_providers"][provider_for_path]:
                    assembly_data["genebuild_providers"][provider_for_path][release_key] = {
                        "release": genebuild_release_info["release"],
                        "paths": {}
                    }

                if dataset_type == 'homologies':
                    try:
                        if genebuild_metadata:
                            temp_paths = self._get_public_paths_bulk(genebuild_metadata, datasets, dataset_type)
                            if temp_paths:
                                homology_path = temp_paths[0]["path"]
                                if homology_path in seen_homology_paths:
                                    continue
                                seen_homology_paths.add(homology_path)
                    except Exception:
                        pass

                provider_datasets[provider_for_path][release_key].append(dataset_info)

        # --- Assembly / genome files ---
        if assembly_dataset_info and genebuild_metadata:
            try:
                assembly_paths = self._get_public_paths_bulk(genebuild_metadata, datasets, 'assembly')
                if assembly_paths:
                    file_paths = self._get_dataset_file_paths(
                        assembly_paths[0]["path"], 'assembly', assembly_level
                    )
                    assembly_data["assembly"] = {"files": file_paths}
            except Exception as e:
                print(f"Error generating assembly paths for genome {genome.genome_uuid}: {e}")

        # --- All other dataset types ---
        for provider, releases in provider_datasets.items():
            for release_key, dataset_list in releases.items():
                release_data = assembly_data["genebuild_providers"][provider][release_key]

                try:
                    if genebuild_metadata:
                        paths = self._get_public_paths_bulk(genebuild_metadata, datasets)

                        for path_info in paths:
                            dataset_type = path_info["dataset_type"]

                            if dataset_type == 'assembly':
                                continue

                            if self._has_released_dataset_bulk(datasets, dataset_type):
                                file_paths = self._get_dataset_file_paths(
                                    path_info["path"], dataset_type
                                )
                                release_data["paths"][dataset_type] = {"files": file_paths}

                except Exception as e:
                    error_msg = f"Error generating paths for genome {genome.genome_uuid}: {e}"
                    if "Required metadata fields are missing" in str(e):
                        error_msg += f" (Provider: {provider}, Release: {release_key})"
                    print(error_msg)


# Compatibility names for existing imports. Version selection lives in the package registry.
SpeciesJSONV1 = SpeciesJSON
SpeciesJSONV1Builder = SpeciesJSONBuilder
