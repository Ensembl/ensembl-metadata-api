"""Contracts for versioned species.json rendering, independent of a database."""
import json
from types import SimpleNamespace as NS

import pytest
from pydantic import ValidationError

from ensembl.production.metadata.api.exports.species_json.species_json_schema_v1 import SpeciesJSONV1Builder
from ensembl.production.metadata.api.exports.species_json.species_json_schema_v2 import SpeciesJSONV2, SpeciesJSONV2Builder


@pytest.fixture(scope='module', autouse=True)
def engine():
    """Schema tests do not require the parent suite's database engine."""
    yield None


@pytest.fixture
def genome_data():
    genome = NS(
        genome_uuid='example', suppressed=0, suppression_details=None,
        organism=NS(scientific_name='Mus musculus', taxonomy_id=10090,
                    species_taxonomy_id=10090, common_name=None, strain='C57BL/6J',
                    strain_type=None, biosample_id='SAM1'),
        assembly=NS(accession='GCA_000001635.9', name='GRCm39', ucsc_name='mm39', level='chromosome'),
    )
    return {'example': {
        'genome': genome,
        'datasets': [{'dataset_type_name': t} for t in ('assembly', 'genebuild', 'homologies', 'short_variants')],
        'genebuild_metadata': {
            'accession': genome.assembly.accession, 'genebuild_source_name': 'ensembl',
            'last_geneset_update': '2026-04',
            'homology_release': ['2026-05-01', '2026-07-01'],
            'variation_release': ['2026-07-01'],
            'release_labels': {'genebuild': {'partial': ['2026-04-21'],
                                           'integrated': ['2026_05', '2026_08']}},
        },
    }}


def test_v2_structure_and_serialization(genome_data, tmp_path):
    model = SpeciesJSONV2Builder().build(genome_data)
    species = model.to_dict()['species']['Mus_musculus']
    assembly = species['assemblies']['GCA_000001635.9']
    release = assembly['ensembl']['2026_04']
    assert 'strain' not in species
    assert assembly['strain'] == 'C57BL/6J'
    assert assembly['ucsc_name'] == 'mm39'
    assert 'assembly' not in assembly
    assert 'chromosomes.tsv.gz' in release['genome_sequence']['files']
    assert 'partial_release' not in release['genome_sequence']
    assert set(release['homologies']) == {'2026_05_01', '2026_07_01'}
    assert release['homologies']['2026_07_01']['files']['homology.tsv.gz'].endswith(
        '/homology/2026_07_01/homology.tsv.gz'
    )
    output = tmp_path / 'species.json'
    model.write_json(output)
    text = output.read_text()
    assert '"integrated_release": ["2026_05", "2026_08"]' in text
    assert 'null' not in text
    assert SpeciesJSONV2.model_validate_json(text).to_dict() == model.to_dict()
    schema = SpeciesJSONV2.model_json_schema()
    assert schema['$defs']['AssemblyEntry']['additionalProperties']['additionalProperties']['$ref'].endswith('/Genebuild')


def test_v1_main_branch_layout(genome_data):
    model = SpeciesJSONV1Builder().build(genome_data)
    species = model.to_dict()['species']['Mus_musculus']
    assembly = species['assemblies']['GCA_000001635.9']
    assert species['strain'] == 'C57BL/6J'
    assert 'ucsc_name' not in assembly
    assert 'genome_sequences' in assembly['assembly']['files']
    assert assembly['assembly']['files']['genome_sequences']['chromosomes.tsv.gz'].endswith(
        '/genome/chromosomes.tsv.gz'
    )
    release = assembly['genebuild_providers']['ensembl']['2026_04']
    assert release['release'] == '2026_04'
    assert 'annotations' in release['paths']['genebuild']['files']
    assert release['paths']['homologies']['files']['homology_data']['homology.tsv.gz'].endswith(
        '/homology/2026_07_01/homology.tsv.gz'
    )
    assert json.loads(model.to_json()) == model.to_dict()


def test_v2_rejects_invalid_provider_dataset():
    with pytest.raises(ValidationError):
        SpeciesJSONV2.model_validate({
            'last_updated': '2026-12-06',
            'species': {'mouse': {'taxid': 10090, 'scientific_name': 'Mus musculus',
                'assemblies': {'GCA_000001635.9': {'ensembl': {'2026_04': {
                    'genebuild': {'files': {'cdna.fa.bgz': {'annotations': 'invalid nesting'}}}
                }}}}}},
        })


def test_empty_v2():
    assert SpeciesJSONV2Builder().build({}).to_dict()['species'] == {}


@pytest.mark.parametrize('version', [1, 2])
def test_version_registry_and_export(version, genome_data, tmp_path, monkeypatch):
    from contextlib import nullcontext
    from ensembl.production.metadata.api.exports import ftp_index
    from ensembl.production.metadata.api.exports.species_json import get_schema_builder

    monkeypatch.setattr(ftp_index, 'DBConnection', lambda uri: NS(session_scope=lambda: nullcontext(None)))
    exporter = ftp_index.FTPMetadataExporter('unused', schema_version=version)
    monkeypatch.setattr(exporter, '_load_all_genome_data', lambda session: genome_data)
    expected = get_schema_builder(version).build(genome_data).to_dict()
    result = exporter.export_to_json()
    # Each build has its own timestamp; compare the version-specific payload.
    assert result['species'] == expected['species']
    output = tmp_path / 'species.json'
    exporter.export_to_json(output)
    assert json.loads(output.read_text())['species'] == expected['species']
    assert exporter.build_ftp_metadata_json()['species'] == expected['species']


def test_version_registry_default_and_invalid_version():
    from ensembl.production.metadata.api.exports.species_json import (
        DEFAULT_SCHEMA_VERSION, SCHEMA_BUILDERS, get_schema_builder,
    )

    assert isinstance(get_schema_builder(), SCHEMA_BUILDERS[DEFAULT_SCHEMA_VERSION])
    with pytest.raises(ValueError, match='Unsupported species.json schema version'):
        get_schema_builder(99)


@pytest.mark.parametrize('dataset_type', [
    'homologies', 'short_variants', 'regulatory_features', 'structural_variants',
])
def test_dated_dataset_release_before_files(dataset_type, genome_data, monkeypatch):
    builder = SpeciesJSONV2Builder()
    data = genome_data['example']
    data['datasets'] = [{'dataset_type_name': dataset_type}]
    data['genebuild_metadata']['release_labels'][dataset_type] = {
        'partial': ['2026-07-01'], 'integrated': ['2026_08'],
    }
    # Regulation/SV FTP filenames are not agreed yet; supply paths independently
    # to verify their common rendering contract without inventing public paths.
    monkeypatch.setattr(builder, '_get_public_paths_bulk', lambda *args: [{
        'dataset_type': dataset_type, 'release_label': '2026-07-01', 'path': 'example',
    }])
    monkeypatch.setattr(builder, '_get_dataset_file_paths', lambda *args: {'data.gz': 'example/data.gz'})
    model = builder.build(genome_data)
    payload = json.loads(model.to_json())
    entry = payload['species']['Mus_musculus']['assemblies']['GCA_000001635.9'][
        'ensembl']['2026_04'][dataset_type]['2026_07_01']
    assert list(entry) == ['partial_release', 'integrated_release', 'files']
    assert entry['partial_release'] == '2026-07-01'
    assert entry['integrated_release'] == ['2026_08']
    assert 'release' not in entry
    assert entry['files'] == {'data.gz': 'example/data.gz'}
    assert SpeciesJSONV2.model_validate_json(model.to_json()).to_dict() == model.to_dict()


@pytest.mark.parametrize('dataset_type,directory,filename', [
    ('homologies', 'homology', 'homology.tsv.gz'),
    ('short_variants', 'variation', 'variation.vcf.gz'),
])
def test_dataset_config_generates_paths_from_release_labels(
    dataset_type, directory, filename, genome_data,
):
    builder = SpeciesJSONV2Builder()
    metadata = genome_data['example']['genebuild_metadata']
    metadata.pop('homology_release')
    metadata.pop('variation_release')
    metadata['release_labels'][dataset_type] = {'partial': ['2026-07-01', '2026-08-01']}
    datasets = [{'dataset_type_name': dataset_type}]
    paths = builder._get_public_paths_bulk(metadata, datasets)
    assert [p['release_label'] for p in paths] == ['2026-07-01', '2026-08-01']
    for path in paths:
        assert path['path'].endswith(f"/{directory}/{path['release_label'].replace('-', '_')}")
        assert builder._get_dataset_file_paths(path['path'], dataset_type) == {
            filename: f"{path['path']}/{filename}",
        }
    metadata['release_labels'][dataset_type]['partial'] = []
    assert builder._get_public_paths_bulk(metadata, datasets) == []


@pytest.mark.parametrize('version', [1, 2])
def test_schema_version_serialized_after_timestamp(version):
    from ensembl.production.metadata.api.exports.species_json import get_schema_builder

    model = get_schema_builder(version).build({})
    for payload in (model.to_dict(), json.loads(model.to_json())):
        assert list(payload) == ['last_updated', 'version', 'species']
        assert payload['version'] == float(version)
    # Default versions must also appear when the model is validated directly.
    direct = type(model).model_validate({'last_updated': '2026-12-07', 'species': {}})
    assert list(direct.to_dict()) == ['last_updated', 'version', 'species']
    assert direct.to_dict()['version'] == float(version)


def test_duplicate_dataset_paths_render_once(genome_data, monkeypatch):
    from collections import Counter
    from ensembl.production.metadata.api.exports.species_json import get_schema_builder

    builder = get_schema_builder(2)
    expected = builder.build(genome_data).to_dict()['species']
    original_paths = builder._get_public_paths_bulk
    original_files = builder._get_dataset_file_paths
    rendered = Counter()

    def duplicate_paths(*args):
        paths = original_paths(*args)
        return paths + paths

    def count_files(path, dataset_type, *args):
        rendered[(dataset_type, path)] += 1
        return original_files(path, dataset_type, *args)

    monkeypatch.setattr(builder, '_get_public_paths_bulk', duplicate_paths)
    monkeypatch.setattr(builder, '_get_dataset_file_paths', count_files)
    genome_data['example']['datasets'] *= 2
    assert builder.build(genome_data).to_dict()['species'] == expected
    assert {kind for kind, path in rendered} == {
        'assembly', 'genebuild', 'homologies', 'short_variants',
    }
    assert all(count == 1 for count in rendered.values())
