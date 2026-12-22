"""Typed recipe inputs. Validate values before interpolating them into node YAML."""

import math
from typing import Any, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


class RecipeParameter(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, allow_inf_nan=False, hide_input_in_errors=True
    )
    type: Literal["int", "float", "string", "bool", "list", "dict"]
    default: Any = None
    gt: Optional[float] = None
    ge: Optional[float] = None
    lt: Optional[float] = None
    le: Optional[float] = None
    allowed: Optional[List[Any]] = Field(default=None, min_length=1)

    @property
    def required(self) -> bool:
        return "default" not in self.model_fields_set

    @model_validator(mode="after")
    def check_definition(self):
        lower = self.gt if self.gt is not None else self.ge
        upper = self.lt if self.lt is not None else self.le
        if (lower is not None or upper is not None) and self.type not in ("int", "float"):
            raise ValueError("Numeric bounds require int or float")
        if (self.gt is not None and self.ge is not None) or (
            self.lt is not None and self.le is not None
        ):
            raise ValueError("Use only one bound on each side")
        if (
            lower is not None
            and upper is not None
            and (lower > upper or (lower == upper and (self.gt is not None or self.lt is not None)))
        ):
            raise ValueError("Empty parameter range")
        for choice in self.allowed or []:
            self.check_value(choice)
        if not self.required:
            self.check_value(self.default)
        return self

    def check_value(self, value: Any) -> None:
        types = {
            "int": (int,),
            "float": (int, float),
            "string": (str,),
            "bool": (bool,),
            "list": (list,),
            "dict": (dict,),
        }
        if type(value) not in types[self.type] or (
            isinstance(value, float) and not math.isfinite(value)
        ):
            raise ValueError(f"expected {self.type}")
        if self.gt is not None and value <= self.gt:
            raise ValueError(f"must be > {self.gt}")
        if self.ge is not None and value < self.ge:
            raise ValueError(f"must be >= {self.ge}")
        if self.lt is not None and value >= self.lt:
            raise ValueError(f"must be < {self.lt}")
        if self.le is not None and value > self.le:
            raise ValueError(f"must be <= {self.le}")
        if self.allowed is not None and value not in self.allowed:
            raise ValueError("not in allowed choices")
