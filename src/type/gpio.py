from typing import TypedDict, Literal


class GpioOutput(TypedDict):
    type: str
    gpio_pin: int
    output: Literal["HIGH", "LOW"]


class GpioInput(TypedDict):
    type: str
    gpio_pin: int
    input: Literal["HIGH", "LOW"]
