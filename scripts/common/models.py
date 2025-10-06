from dataclasses import dataclass
from typing import Any, TypedDict


@dataclass
class GlossaryEntry(TypedDict):
    """Define a estrutura de tipo para uma entrada individual no glossário."""

    description: str
    data_layer: str
    new_variable_name: str | None
    source_columns: list[str]
    values: dict[str, str]


@dataclass
class QuarantineRecord(TypedDict):
    """Define a estrutura de um registro enviado para a camada de quarentena."""

    original_data: dict[str, Any]
    failure_reason: list[str]
    failure_timestamp: str
    job_name: str
