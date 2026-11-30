from typing import TypedDict


class MoistureReading(TypedDict):
    type: str
    plant_id: int
    moisture: float
