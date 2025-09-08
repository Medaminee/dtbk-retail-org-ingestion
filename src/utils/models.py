from dataclasses import dataclass


@dataclass(frozen=True)
class DeltaTable:
    catalog: str
    schema: str
    table: str

    @property
    def fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"
