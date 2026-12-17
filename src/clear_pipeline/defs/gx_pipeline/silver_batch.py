from dataclasses import dataclass, field


@dataclass(frozen=True)
class SilverBatch:
    inputs: list[dict]
    refused: dict[str, str] = field(default_factory=dict)
