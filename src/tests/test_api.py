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
"""
Unit tests for api module
"""

from pathlib import Path
from shutil import copyfile

import pytest
from ensembl.utils.database import UnitTestDB

from ensembl.production.metadata.api.adaptors.genome import *


@pytest.mark.parametrize("test_dbs", [[{"src": Path(__file__).parent / "databases/ensembl_genome_metadata"},
                                        {"src": Path(__file__).parent / "databases/ncbi_taxonomy"}]], indirect=True)
class TestApi:
    dbc = None  # type: UnitTestDB

    def test_get_blast_path(self, test_dbs):
        genome_adapter = GenomeAdaptor(
            test_dbs["ensembl_genome_metadata"].dbc.url,
            test_dbs["ncbi_taxonomy"].dbc.url,
        )
        genome_uuid = "a7335667-93e7-11ec-a39d-005056b38ce3"

        assert genome_adapter.get_blast_path(genome_uuid) == (
            "release-5/blast/a7335667-93e7-11ec-a39d-005056b38ce3"
        )

    def test_get_blast_path_requires_genome_uuid(self, test_dbs):
        genome_adapter = GenomeAdaptor(
            test_dbs["ensembl_genome_metadata"].dbc.url,
            test_dbs["ncbi_taxonomy"].dbc.url,
        )

        with pytest.raises(ValueError, match="genome_uuid is required"):
            genome_adapter.get_blast_path("")

    def test_get_blast_path_rejects_unknown_genome(self, test_dbs):
        genome_adapter = GenomeAdaptor(
            test_dbs["ensembl_genome_metadata"].dbc.url,
            test_dbs["ncbi_taxonomy"].dbc.url,
        )
        genome_uuid = "00000000-0000-0000-0000-000000000000"

        with pytest.raises(ValueError, match=f"Genome with UUID {genome_uuid} not found"):
            genome_adapter.get_blast_path(genome_uuid)

    def test_get_public_path(self, test_dbs):
        genome_adapter = GenomeAdaptor(test_dbs['ensembl_genome_metadata'].dbc.url, test_dbs['ncbi_taxonomy'].dbc.url)
        genome_uuid = 'a733574a-93e7-11ec-a39d-005056b38ce3'
        paths = genome_adapter.get_public_path(genome_uuid, dataset_type='all')
        assert len(paths) == 4
        # assert all("/genebuild/" in path for path in paths)
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='genebuild')
        assert path[0]['path'] == 'GCA/000/146/045/2/community/2018_10/geneset'
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='assembly')
        assert path[0]['path'] == 'GCA/000/146/045/2/community/2018_10/genome'
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='variation')
        assert path[0]['path'] == 'GCA/000/146/045/2/community/2018_10/variation/2023_06_15'
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='homologies')
        assert path[0]['path'] == 'GCA/000/146/045/2/community/2018_10/homology/2023_06_15'
        with pytest.raises(TypeNotFoundException):
            genome_adapter.get_public_path(genome_uuid, dataset_type='regulatory_features')
            # assert path[0]['path'] == 'Saccharomyces_cerevisiae_S288c/GCA_000146045.2/ensembl/regulation'

    def test_default_public_path(self, test_dbs):
        genome_adapter = GenomeAdaptor(test_dbs['ensembl_genome_metadata'].dbc.url, test_dbs['ncbi_taxonomy'].dbc.url)
        genome_uuid = 'a7335667-93e7-11ec-a39d-005056b38ce3'
        # Homo sapien GRCH38
        paths = genome_adapter.get_public_path(genome_uuid, dataset_type='all')
        assert len(paths) == 4
        # assert all("/genebuild/" in path for path in paths)
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='genebuild')
        assert path[0]['path'] == 'GCA/000/001/405/29/ensembl/2023_03/geneset'
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='assembly')
        assert path[0]['path'] == 'GCA/000/001/405/29/ensembl/2023_03/genome'
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='variation')
        assert path[0]['path'] == 'GCA/000/001/405/29/ensembl/2023_03/variation/2023_06_15'
        path = genome_adapter.get_public_path(genome_uuid, dataset_type='homologies')
        assert path[0]['path'] == 'GCA/000/001/405/29/ensembl/2023_03/homology/2023_06_15'

    def test_public_path_uses_genome_annotation_metadata(self, test_dbs):
        genome_adapter = GenomeAdaptor(
            test_dbs["ensembl_genome_metadata"].dbc.url, test_dbs["ncbi_taxonomy"].dbc.url
        )
        genome_uuid = "a733574a-93e7-11ec-a39d-005056b38ce3"

        with genome_adapter.metadata_db.session_scope() as session:
            genome = session.execute(select(Genome).where(Genome.genome_uuid == genome_uuid)).scalar_one()
            genome.annotation_source = "Imported_Annotation"
            genome.genebuild_date = "2024-09"

        path = genome_adapter.get_public_path(genome_uuid, dataset_type="genebuild")

        assert path == [
            {"dataset_type": "genebuild", "path": "GCA/000/146/045/2/imported_annotation/2024_09/geneset"}
        ]

    def test_public_path_resolves_structural_variant_release(self, tmp_path):
        databases = Path(__file__).parent / "databases"
        metadata_path = tmp_path / "metadata.db"
        copyfile(databases / "ensembl_genome_metadata.db", metadata_path)
        genome_adapter = GenomeAdaptor(
            f"sqlite:///{metadata_path}", f"sqlite:///{databases / 'ncbi_taxonomy.db'}"
        )
        genome_uuid = "a7335667-93e7-11ec-a39d-005056b38ce3"
        dataset_type = "structural_variants"

        with genome_adapter.metadata_db.session_scope() as session:
            genome = session.execute(select(Genome).where(Genome.genome_uuid == genome_uuid)).scalar_one()
            dataset_type_id = session.execute(
                select(DatasetType.dataset_type_id).where(DatasetType.name == dataset_type)
            ).scalar_one()
            source_id = session.execute(select(Dataset.dataset_source_id).limit(1)).scalar_one()
            dataset = Dataset(
                dataset_type_id=dataset_type_id,
                dataset_source_id=source_id,
                name="test_structural_variants",
                label="Test structural variants",
                status=DatasetStatus.RELEASED,
            )
            session.add_all(
                [
                    GenomeDataset(dataset=dataset, genome=genome, release_id=5, is_current=False),
                    GenomeDataset(dataset=dataset, genome=genome, release_id=6, is_current=True),
                ]
            )

        path_prefix = "GCA/000/001/405/29/ensembl/2023_03/variation"
        current_path = {"dataset_type": dataset_type, "path": f"{path_prefix}/2025_06_15"}
        historical_path = {"dataset_type": dataset_type, "path": f"{path_prefix}/2023_06_15"}
        assert genome_adapter.get_public_path(genome_uuid, dataset_type) == [current_path]
        assert genome_adapter.get_public_path(genome_uuid, dataset_type, release="2025-06-15") == [
            current_path
        ]
        assert genome_adapter.get_public_path(genome_uuid, dataset_type, release="2023-06-15") == [
            historical_path
        ]
        assert current_path in genome_adapter.get_public_path(genome_uuid)
        assert genome_adapter.get_public_path(genome_uuid, "variation") == [
            {"dataset_type": "short_variants", "path": f"{path_prefix}/2023_06_15"}
        ]
        with pytest.raises(TypeNotFoundException, match=dataset_type):
            genome_adapter.get_public_path(genome_uuid, dataset_type, release="2022-11-18")
