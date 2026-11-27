from typing import Literal, TypedDict


class MoistureReading(TypedDict):
    plant_id: int
    moisture: float


class ReadMoistureAction(TypedDict):
    type: Literal["READ_MOISTURE"]
    plant_id: int
    moisture: float
