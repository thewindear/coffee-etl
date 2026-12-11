"""Table-level write configuration and metadata resolution."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from pydantic import BaseModel

from coffee_etl.core.contracts import WriteMode, resolve_table_name


@dataclass(frozen=True)
class TableWriteConfig:
    """Declarative database write strategy for a single target table."""

    table_name: str
    write_mode: WriteMode = WriteMode.INSERT
    conflict_keys: tuple[str, ...] = ()
    version_field: str | None = None
    update_fields: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        requires_keys = {
            WriteMode.UPSERT,
            WriteMode.INSERT_IGNORE,
            WriteMode.MERGE_BY_SELECT,
        }
        if self.write_mode in requires_keys and not self.conflict_keys:
            raise ValueError(
                f"table '{self.table_name}' with write_mode={self.write_mode.value!r} "
                "requires non-empty conflict_keys"
            )
        if self.version_field is not None and not self.conflict_keys:
            raise ValueError(
                f"table '{self.table_name}' with version_field={self.version_field!r} "
                "requires non-empty conflict_keys"
            )


def resolve_table_write_config(
    sample: BaseModel | type[BaseModel],
    *,
    overrides: Mapping[str, TableWriteConfig] | None = None,
) -> TableWriteConfig:
    """Resolve TableWriteConfig from explicit overrides or TableModel class attributes."""
    if isinstance(sample, BaseModel):
        model_cls = type(sample)
        table_name = resolve_table_name(sample)
    else:
        model_cls = sample
        raw_name = getattr(model_cls, "__table_name__", None)
        table_name = (
            raw_name.strip()
            if isinstance(raw_name, str) and raw_name.strip()
            else model_cls.__name__.lower()
        )

    if overrides and table_name in overrides:
        return overrides[table_name]

    raw_mode = getattr(model_cls, "__write_mode__", WriteMode.INSERT)
    write_mode = raw_mode if isinstance(raw_mode, WriteMode) else WriteMode(str(raw_mode))

    raw_keys = getattr(model_cls, "__conflict_keys__", ())
    conflict_keys = tuple(str(k) for k in raw_keys) if raw_keys else ()

    raw_version = getattr(model_cls, "__version_field__", None)
    version_field = str(raw_version) if raw_version else None

    raw_updates = getattr(model_cls, "__update_fields__", None)
    update_fields = tuple(str(f) for f in raw_updates) if raw_updates is not None else None

    return TableWriteConfig(
        table_name=table_name,
        write_mode=write_mode,
        conflict_keys=conflict_keys,
        version_field=version_field,
        update_fields=update_fields,
    )
