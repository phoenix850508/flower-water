from typing import Literal, TypedDict


class MoistureRequest(TypedDict):
    type: str
    req_id: int
    req_type: Literal["REQ"]
    plant_id: int


class MoistureReading(TypedDict):
    type: str
    req_id: int
    req_type: Literal["RES"]
    plant_id: int
    moisture: float
