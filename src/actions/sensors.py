from typing import Any, Literal, TypedDict
from type.moisture_reading import MoistureReading, ReadMoistureAction
from type.gpio import GpioOutput, GpioInput

READ_MOISTURE = "READ_MOISTURE"


def read_moisture(data: MoistureReading) -> ReadMoistureAction:
    return {
        "type": READ_MOISTURE,
        "plant_id": data["plant_id"],
        "moisture": data["moisture"],
    }


GPIO_OUTPUT = "GPIO_OUTPUT"


def gpio_output(data: GpioOutput) -> GpioOutput:
    return {
        "gpio_pin": data["gpio_pin"],
        "output": data["output"],
    }


READ_GPIO_INPUT = "READ_GPIO_INPUT"


def read_gpio_input(data: GpioOutput) -> GpioInput:
    return {
        "gpio_pin": data["gpio_pin"],
        "output": data["output"],
    }


class Action:
    type.Union[ReadMoistureAction, GpioOutput, GpioInput]


def sensor_action_type(
    action: Action,
) -> Literal["READ_MOISTURE", "GPIO_OUTPUT", "READ_GPIO_INPUT"]:
    return action["type"]
