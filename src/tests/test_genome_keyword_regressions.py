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
Regression tests for the EnsemblSite join and the TOLID filter in GenomeAdaptor.
"""

from pathlib import Path
from shutil import copyfile

import pytest

from ensembl.production.metadata.api.adaptors import GenomeAdaptor
from ensembl.production.metadata.api.adaptors.base import cfg
from ensembl.production.metadata.api.models import EnsemblSite, Organism

DATABASES = Path(__file__).parent / "databases"
NO_KEYWORDS = dict(
    tolid=None,
    assembly_accession_id=None,
    assembly_name=None,
    ensembl_name=None,
    common_name=None,
    scientific_name=None,
    scientific_parlance_name=None,
    species_taxonomy_id=None,
)


def _adaptor_on_copy(tmp_path: Path) -> GenomeAdaptor:
    """Return a GenomeAdaptor on a private copy of the metadata fixture, so test writes stay local."""
    metadata_path = tmp_path / "metadata.db"
    copyfile(DATABASES / "ensembl_genome_metadata.db", metadata_path)
    return GenomeAdaptor(f"sqlite:///{metadata_path}", f"sqlite:///{DATABASES / 'ncbi_taxonomy.db'}")


def _fetch_by_keyword(adaptor: GenomeAdaptor, **keyword):
    return adaptor.fetch_genome_by_specific_keyword(**{**NO_KEYWORDS, **keyword})


def _add_other_site(adaptor: GenomeAdaptor) -> None:
    with adaptor.metadata_db.session_scope() as session:
        session.add(EnsemblSite(name="test_mirror", label="Test mirror", uri="https://mirror.example.org"))


def _row_keys(rows):
    return sorted((row.Genome.genome_id, row.EnsemblRelease.release_id) for row in rows)


def _site_ids(rows):
    return {str(row.EnsemblSite.site_id) for row in rows}


@pytest.mark.parametrize("test_dbs", [[{"src": DATABASES / "ensembl_genome_metadata"},
                                        {"src": DATABASES / "ncbi_taxonomy"}]], indirect=True)
class TestGenomeKeywordRegressions:

    def test_specific_keyword_site_join_ignores_other_sites(self, tmp_path):
        adaptor = _adaptor_on_copy(tmp_path)
        before = _row_keys(_fetch_by_keyword(adaptor, scientific_name="Homo sapiens"))
        assert before, "fixture must contain current released Homo sapiens genomes"

        _add_other_site(adaptor)
        rows = _fetch_by_keyword(adaptor, scientific_name="Homo sapiens")

        assert _row_keys(rows) == before
        assert _site_ids(rows) == {str(cfg.ensembl_site_id)}

    def test_release_version_site_join_ignores_other_sites(self, tmp_path):
        adaptor = _adaptor_on_copy(tmp_path)
        version = _fetch_by_keyword(adaptor, scientific_name="Homo sapiens")[0].EnsemblRelease.version
        before = _row_keys(adaptor.fetch_genome_by_release_version(version))
        assert before

        _add_other_site(adaptor)
        rows = adaptor.fetch_genome_by_release_version(version)

        assert _row_keys(rows) == before
        assert _site_ids(rows) == {str(cfg.ensembl_site_id)}

    def test_specific_keyword_tol_id_uses_organism(self, tmp_path):
        adaptor = _adaptor_on_copy(tmp_path)
        human_rows = _fetch_by_keyword(adaptor, scientific_name="Homo sapiens")
        organism_id = human_rows[0].Organism.organism_id
        expected = _row_keys(row for row in human_rows if row.Organism.organism_id == organism_id)
        with adaptor.metadata_db.session_scope() as session:
            session.get(Organism, organism_id).tol_id = "mTestTol1"

        rows = _fetch_by_keyword(adaptor, tolid="MTESTTOL1")

        assert _row_keys(rows) == expected
        assert {row.Organism.tol_id for row in rows} == {"mTestTol1"}
