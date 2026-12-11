"""Versioned Pydantic species.json schemas and query-result builders.

Change DEFAULT_SCHEMA_VERSION to select the default for all export entry points.
Register new layouts in SCHEMA_BUILDERS; class names stay independent of versions.
"""

from . import species_json_schema_v1 as v1, species_json_schema_v2 as v2

DEFAULT_SCHEMA_VERSION = 2
SCHEMA_BUILDERS = {1: v1.SpeciesJSONBuilder, 2: v2.SpeciesJSONBuilder}


def get_schema_builder(version=DEFAULT_SCHEMA_VERSION):
    """Create the builder for a supported species.json layout."""
    try:
        builder = SCHEMA_BUILDERS[version]
    except (KeyError, TypeError):
        choices = ", ".join(map(str, SCHEMA_BUILDERS))
        raise ValueError(f"Unsupported species.json schema version {version!r}; choose {choices}") from None
    return builder()
