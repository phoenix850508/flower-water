from typing import Dict, Literal


class GpioOutput(Dict):
    type: str
    gpio_pin: int
    output: Literal["HIGH", "LOW"]


class GpioInput(Dict):
    type: str
    gpio_pin: int
    input: Literal["HIGH", "LOW"]
