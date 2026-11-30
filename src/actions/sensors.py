from typing import Literal, TypedDict
from type.moisture_reading import MoistureReading
from type.gpio import GpioOutput, GpioInput


def read_moisture(data: MoistureReading) -> MoistureReading:
    return {
        "type": "READ_MOISTURE",
        "plant_id": data["plant_id"],
        "moisture": data["moisture"],
    }


def gpio_output(data: GpioOutput) -> GpioOutput:
    return {
        "type": "GPIO_OUTPUT",
        "gpio_pin": data["gpio_pin"],
        "output": data["output"],
    }


def gpio_input(data: GpioInput) -> GpioInput:
    return {
        "type": "READ_GPIO_INPUT",
        "gpio_pin": data["gpio_pin"],
        "output": data["output"],
    }


ActionType = Literal["READ_MOISTURE", "GPIO_OUTPUT", "READ_GPIO_INPUT"]
SensorAction = MoistureReading | GpioOutput | GpioInput
