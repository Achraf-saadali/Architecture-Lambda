"""Le registre et les contrats Avro doivent rester cohérents."""
import json
import pytest
from lambda_arch.datasets import DATASETS, load_schema, schema_fields

@pytest.mark.parametrize("ds", DATASETS.values(), ids=lambda d: d.name)
def test_schema_is_valid(ds):
    fields = schema_fields(ds.schema_file)
    assert {"event_id", "event_time"} <= set(fields)
    assert ds.dimension in fields
    json.loads(load_schema(ds.schema_file))

def test_measures_are_unique_and_labelled():
    ds = DATASETS["retail"]
    assert len(ds.measure_names) == len(set(ds.measure_names))
    assert "events" in ds.measure_names and "revenue" in ds.measure_names
    assert all(ds.label(m) != m for m in ds.measure_names)

def test_single_topic_and_directories(tmp_path, monkeypatch):
    from lambda_arch.common import init_dirs
    from lambda_arch.config import Settings
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    init_dirs.main()
    settings = Settings.from_env()
    assert len({ds.topic for ds in DATASETS.values()}) == 1
    assert all(path.is_dir() for path in settings.all_table_dirs())
