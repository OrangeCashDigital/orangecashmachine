from market_data.infrastructure.storage.iceberg.schemas import BRONZE_SCHEMA


def test_bronze_schema_declares_run_id() -> None:
    field = BRONZE_SCHEMA.find_field("run_id")

    assert field.field_id == 12
    assert not field.required
