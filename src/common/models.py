from dataclasses import dataclass
from typing import TypedDict


@dataclass
class GlossaryEntry(TypedDict):
    """Define a estrutura de tipo para uma entrada individual no glossário."""

    description: str
    data_layer: str
    new_variable_name: str | None
    source_columns: list[str]
    values: dict[str, str]
