from typing import Dict, Literal


class GpioOutput(Dict):
    gpio_pin: int
    output: Literal["HIGH", "LOW"]


class GpioInput(Dict):
    gpio_pin: int
    input: Literal["HIGH", "LOW"]
