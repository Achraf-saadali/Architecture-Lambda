"""Le registre et les contrats Avro doivent rester cohérents entre eux."""
import json

import pytest

from lambda_arch.datasets import DATASETS, load_schema, schema_fields


@pytest.mark.parametrize("ds", DATASETS.values(), ids=lambda d: d.name)
def test_schema_is_valid_json_and_contains_required_fields(ds):
    fields = schema_fields(ds.schema_file)
    assert {"event_id", "event_time"} <= set(fields)
    assert ds.dimension in fields
    json.loads(load_schema(ds.schema_file))


@pytest.mark.parametrize("ds", DATASETS.values(), ids=lambda d: d.name)
def test_measures_are_unique_and_labelled(ds):
    names = ds.measure_names
    assert len(names) == len(set(names))
    assert "events" in names and "revenue" in names
    assert all(ds.label(m) != m for m in names)


def test_topics_are_distinct():
    topics = [d.topic for d in DATASETS.values()]
    assert len(topics) == len(set(topics))


def test_init_dirs_creates_every_table_directory(tmp_path, monkeypatch):
    from lambda_arch.common import init_dirs
    from lambda_arch.config import Settings

    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    init_dirs.main()
    settings = Settings.from_env()
    assert all(p.is_dir() for p in settings.all_table_dirs(list(DATASETS)))
