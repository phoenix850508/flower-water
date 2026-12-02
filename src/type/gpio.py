from typing import TypedDict, Literal


class GpioOutput(TypedDict):
    type: str
    gpio_pin: int
    output: Literal["HIGH", "LOW"]


class GpioRequest(TypedDict):
    type: str
    req_id: int
    req_type: Literal["REQ"]
    gpio_pin: int


class GpioInputReading(TypedDict):
    type: str
    req_id: int
    req_type: Literal["RES"]
    gpio_pin: int
    input: Literal["HIGH", "LOW"]
