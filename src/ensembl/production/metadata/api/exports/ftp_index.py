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

import argparse
import sys
from collections import defaultdict

from ensembl.utils.database import DBConnection
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from ensembl.production.metadata.api.exports.species_json import (
    DEFAULT_SCHEMA_VERSION, SCHEMA_BUILDERS, get_schema_builder,
)
from ensembl.production.metadata.api.exports.species_json.species_json_schema_v2 import (
    SpeciesJSONBuilder, drop_none, format_accession_path, to_json,
)
from ensembl.production.metadata.api.models.assembly import Assembly
from ensembl.production.metadata.api.models.dataset import Dataset, DatasetType, DatasetAttribute, DatasetSource, \
    DatasetStatus, Attribute
from ensembl.production.metadata.api.models.genome import Genome, GenomeDataset, GenomeRelease
from ensembl.production.metadata.api.models.organism import Organism
from ensembl.production.metadata.api.models.release import EnsemblRelease, ReleaseStatus


class FTPMetadataExporter(SpeciesJSONBuilder):
    """
    Independent class for generating FTP metadata JSON structure.
    Builds hierarchical data organised by species -> assemblies -> providers -> releases.

    New FTP path structure
    ----------------------
    {accession_path}/{annotation_source}/{geneset_date}/
        geneset/          <- genebuild files
        genome/           <- assembly / repeat-masked genome files
        homology/{date}/  <- homology files  (partial release date)
        variation/{date}/ <- variation files (partial release date, if present)

    Index files (.fai, .gzi, .csi) and checksum files (md5sum.txt) are
    intentionally excluded from the JSON listing.
    """

    def __init__(self, metadata_uri, schema_version=DEFAULT_SCHEMA_VERSION):
        self._schema_builder = get_schema_builder(schema_version)
        self.schema_version = schema_version
        self.metadata_db = DBConnection(metadata_uri)

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def export_to_json(self, output_file=None):
        """
        Export FTP metadata to JSON format.

        Args:
            output_file: Optional file path to write JSON. If None, returns dict.

        Returns:
            dict: Metadata structure if output_file is None
        """
        metadata = self._build_ftp_metadata()
        if output_file:
            metadata.write_json(output_file)
            return None
        return metadata.to_dict()

    def build_ftp_metadata_json(self):
        """Fetch metadata and render the selected validated species.json structure."""
        return self._build_ftp_metadata().to_dict()

    def _build_ftp_metadata(self):
        """Load query results and return the selected Pydantic document."""
        with self.metadata_db.session_scope() as session:
            genome_data = self._load_all_genome_data(session)
            return self._schema_builder.build(genome_data)

    # ------------------------------------------------------------------
    # Data loading
    # ------------------------------------------------------------------

    def _load_all_genome_data(self, session):
        """Load all genome data in bulk queries to minimise database round trips."""

        # --- Genomes with at least one released dataset or released genome-release ---
        genomes_query = select(Genome).options(
            selectinload(Genome.organism),
            selectinload(Genome.assembly),
            selectinload(Genome.genome_releases).selectinload(GenomeRelease.ensembl_release)
        ).outerjoin(GenomeRelease).outerjoin(EnsemblRelease).outerjoin(GenomeDataset).outerjoin(Dataset).where(
            (Dataset.status == DatasetStatus.RELEASED) |
            (EnsemblRelease.status == ReleaseStatus.RELEASED)
        ).distinct()

        genomes = session.execute(genomes_query).scalars().all()
        genome_uuids = [g.genome_uuid for g in genomes]

        if not genome_uuids:
            return {}

        # --- Released datasets for all genomes ---
        datasets_query = select(
            Genome.genome_uuid,
            Dataset,
            DatasetType.name.label('dataset_type_name'),
            DatasetSource.name.label('dataset_source_name')
        ).select_from(
            GenomeDataset
        ).join(
            Genome, GenomeDataset.genome_id == Genome.genome_id
        ).join(
            Dataset, GenomeDataset.dataset_id == Dataset.dataset_id
        ).join(
            DatasetType, Dataset.dataset_type_id == DatasetType.dataset_type_id
        ).join(
            DatasetSource, Dataset.dataset_source_id == DatasetSource.dataset_source_id
        ).where(
            Genome.genome_uuid.in_(genome_uuids),
            Dataset.status == DatasetStatus.RELEASED
        )

        dataset_results = session.execute(datasets_query).all()
        dataset_ids = [r.Dataset.dataset_id for r in dataset_results]

        # --- Dataset attributes ---
        attributes_query = select(
            DatasetAttribute.dataset_id,
            Attribute.name.label('attribute_name'),
            DatasetAttribute.value
        ).join(
            Attribute, DatasetAttribute.attribute_id == Attribute.attribute_id
        ).where(
            DatasetAttribute.dataset_id.in_(dataset_ids)
        ) if dataset_ids else select().where(False)

        attribute_results = session.execute(attributes_query).all()

        # --- Genebuild metadata (annotation source + geneset date) ---
        genebuild_query = (
            select(
                Genome.genome_uuid,
                Organism.scientific_name,
                Assembly.accession,
                Genome.annotation_source.label("genebuild_source_name"),
                Genome.genebuild_date.label("last_geneset_update"),
            )
            .select_from(Genome)
            .join(Organism, Genome.organism_id == Organism.organism_id)
            .join(Assembly, Genome.assembly_id == Assembly.assembly_id)
            .where(Genome.genome_uuid.in_(genome_uuids))
        )

        genebuild_results = session.execute(genebuild_query).all()

        # --- Partial / integrated release labels per dataset type ---
        # Partial labels provide the sub-directory date component under homology/ and variation/.
        # is_current=True, released status; archive releases count as integrated.
        releases_query = select(
            Genome.genome_uuid,
            DatasetType.name.label('dataset_type_name'),
            EnsemblRelease.release_type,
            EnsemblRelease.label
        ).select_from(
            EnsemblRelease
        ).join(
            GenomeDataset
        ).join(
            Dataset, GenomeDataset.dataset_id == Dataset.dataset_id
        ).join(
            DatasetType, Dataset.dataset_type_id == DatasetType.dataset_type_id
        ).join(
            Genome, GenomeDataset.genome_id == Genome.genome_id
        ).where(
            Genome.genome_uuid.in_(genome_uuids),
            Dataset.status == DatasetStatus.RELEASED,
            GenomeDataset.is_current == True,
            EnsemblRelease.release_type.in_(['partial', 'integrated', 'archive'])
        ).order_by(EnsemblRelease.release_id)

        releases_results = session.execute(releases_query).all()

        # --- Assemble per-genome release lookup ---
        # genome_uuid -> dataset_type -> {'partial': [labels], 'integrated': [labels]}, oldest to newest
        releases_by_genome = defaultdict(lambda: defaultdict(lambda: {'partial': [], 'integrated': []}))
        for result in releases_results:
            release_type = 'integrated' if result.release_type == 'archive' else result.release_type
            labels = releases_by_genome[result.genome_uuid][result.dataset_type_name][release_type]
            if result.label not in labels:
                labels.append(result.label)

        # --- Build genome_data dict ---
        genome_data = {}

        for genome in genomes:
            genome_data[genome.genome_uuid] = {
                'genome': genome,
                'datasets': [],
                'attributes': {},
                'genebuild_metadata': None
            }

        for result in dataset_results:
            if result.genome_uuid in genome_data:
                genome_data[result.genome_uuid]['datasets'].append({
                    'dataset': result.Dataset,
                    'dataset_type_name': result.dataset_type_name,
                    'dataset_source_name': result.dataset_source_name
                })

        attributes_by_dataset = defaultdict(dict)
        for result in attribute_results:
            attributes_by_dataset[result.dataset_id][result.attribute_name] = result.value

        for genome_uuid, data in genome_data.items():
            for dataset_info in data['datasets']:
                dataset_id = dataset_info['dataset'].dataset_id
                dataset_info['attributes'] = attributes_by_dataset.get(dataset_id, {})

        for result in genebuild_results:
            if result.genome_uuid in genome_data:
                genome_releases = releases_by_genome.get(result.genome_uuid, {})
                genome_data[result.genome_uuid]['genebuild_metadata'] = {
                    'scientific_name': result.scientific_name,
                    'accession': result.accession,
                    'genebuild_source_name': result.genebuild_source_name,
                    'last_geneset_update': result.last_geneset_update,
                    # All partial release labels (oldest to newest); each becomes its own sub-directory
                    # under homology/ or variation/. An empty list means the dataset type is omitted.
                    'homology_release': genome_releases.get('homologies', {}).get('partial', []),
                    'variation_release': genome_releases.get('short_variants', {}).get('partial', []),
                    # Partial / integrated release labels per dataset type, written into each dataset-type block.
                    'release_labels': genome_releases,
                }

        return genome_data


def main() -> None:
    """Main entry point for the script."""
    parser = argparse.ArgumentParser(
        description="Generate index files for the FTP"
    )
    parser.add_argument(
        "--metadata-uri",
        required=True,
        help="Database URI for the metadata database"
    )
    parser.add_argument(
        "--output-path",
        default="species.json",
        help="Output path for the JSON file. Defaults to species.json in the current directory."
    )
    parser.add_argument(
        "--schema-version", type=int, choices=tuple(SCHEMA_BUILDERS), default=DEFAULT_SCHEMA_VERSION,
        help="species.json schema version (default: %(default)s)",
    )
    args = parser.parse_args()

    try:
        exporter = FTPMetadataExporter(metadata_uri=args.metadata_uri, schema_version=args.schema_version)
        exporter.export_to_json(args.output_path)
        print(f"Metadata exported to {args.output_path}")
    except ValueError as e:
        print(e)
        sys.exit(1)
    except Exception as e:
        print(f"Error generating FTP metadata: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
