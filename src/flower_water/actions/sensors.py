from collections.abc import Callable
from typing import Any, Literal, cast
from flower_water.type.moisture import MoistureReading, MoistureRequest
from flower_water.type.gpio import GpioInputReading, GpioOutput, GpioRequest
from flower_water.type.response import ResponseError

ActionType = Literal[
    "REQUEST_MOISTURE",
    "READ_MOISTURE",
    "GPIO_OUTPUT",
    "REQUEST_GPIO_INPUT",
    "READ_GPIO_INPUT",
    "RESPONSE_ERROR",
]
SensorReqAction = MoistureRequest | GpioRequest
SensorResAction = MoistureReading | GpioInputReading | ResponseError
SensorAction = (
    MoistureRequest
    | MoistureReading
    | GpioOutput
    | GpioRequest
    | GpioInputReading
    | ResponseError
)


def action_creator[T](_shape: type[T], action_type: ActionType) -> Callable[[Any], T]:
    # 利用 [T] 去推斷 data shape，所有 action 可以利用 _shape 去做檢查沒有帶入的參數
    def create(data: Any) -> T:
        return cast(T, {**data, "type": action_type})

    return create


moisture_request = action_creator(MoistureRequest, "REQUEST_MOISTURE")
moisture_reading = action_creator(MoistureReading, "READ_MOISTURE")
gpio_output = action_creator(GpioOutput, "GPIO_OUTPUT")
gpio_request = action_creator(GpioRequest, "REQUEST_GPIO_INPUT")
gpio_input_reading = action_creator(GpioInputReading, "READ_GPIO_INPUT")

ACTION_CREATORS: dict[ActionType, Callable[[Any], SensorAction]] = {
    "REQUEST_MOISTURE": moisture_request,
    "READ_MOISTURE": moisture_reading,
    "GPIO_OUTPUT": gpio_output,
    "REQUEST_GPIO_INPUT": gpio_request,
    "READ_GPIO_INPUT": gpio_input_reading,
}


def create_action(action_type: ActionType, data: Any) -> SensorAction:
    """依 action type 找到對應的 creator 建立 action。"""
    return ACTION_CREATORS[action_type](data)


def response_error(req: Any, e: Exception) -> ResponseError:
    req_id = req.get("req_id") if isinstance(req, dict) else None
    return {
        "type": "RESPONSE_ERROR",
        "req_id": req_id,
        "req_type": "RES",
        "error": repr(e),
    }
