from typing import Literal
from type.moisture_reading import MoistureReading, MoistureRequest
from type.gpio import GpioOutput, GpioInput


def moisture_request(data: MoistureRequest) -> MoistureRequest:
    return {
        "req_id": data["req_id"],
        "req_type": data["req_type"],
        "type": "REQUEST_MOISTURE",
        "plant_id": data["plant_id"],
    }


def moisture_reading(data: MoistureReading) -> MoistureReading:
    return {
        "req_id": data["req_id"],
        "req_type": data["req_type"],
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
        "output": data["input"],
    }


ActionType = Literal[
    "REQUEST_MOISTURE", "READ_MOISTURE", "GPIO_OUTPUT", "READ_GPIO_INPUT"
]
SensorReqAction = MoistureRequest
SensorResAction = MoistureReading
SensorAction = MoistureRequest | MoistureReading | GpioOutput | GpioInput
