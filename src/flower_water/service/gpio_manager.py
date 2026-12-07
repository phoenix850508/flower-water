from collections.abc import Callable
import logging
from typing import Literal, cast

from gpiozero import DigitalInputDevice
from reactivex import Observable, operators as ops

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc
from flower_water.actions.sensors import SensorAction, gpio_input_reading
from flower_water.type.gpio import GpioOutput, GpioRequest

from gpiozero import OutputDevice
import time

GpioLevel = Literal["HIGH", "LOW"]
GPIO_OUTPUT_TIMER = 10


class GpioManager:
    def __init__(
        self,
        dispatch: DispatchFunc,
        send: SendFunc,
        actions: Observable[SensorAction],
    ):
        self.dispatch = dispatch
        self.send = send
        self.actions = actions

    def start(self) -> None:
        self._on_response(self._get_gpio_value)

    def _get_gpio_value(self, req: GpioRequest) -> GpioLevel:
        gpio_pin: int = req["gpio_pin"]
        gpio_level: GpioLevel = "HIGH" if DigitalInputDevice(gpio_pin).value else "LOW"
        logging.info("PIN %d: %s", gpio_pin, gpio_level)
        return gpio_level

    def _on_response(self, read_gpio: Callable[[GpioRequest], GpioLevel]):
        self.actions.pipe(
            _of_gpio_request(),
            ops.map(
                lambda req: self.dispatch(
                    gpio_input_reading(
                        {
                            "req_id": req["req_id"],
                            "req_type": "RES",
                            "gpio_pin": req["gpio_pin"],
                            "value": read_gpio(req),
                        }
                    )
                )
            ),
        ).subscribe()

    def output_gpio(self, gpio_output: GpioOutput):
        relay = OutputDevice(
            gpio_output["gpio_pin"], active_high=True, initial_value=False
        )
        relay.on()
        time.sleep(GPIO_OUTPUT_TIMER)
        relay.off()


def _of_gpio_request() -> Callable[[Observable[SensorAction]], Observable[GpioRequest]]:
    def is_gpio_req(req_action: SensorAction) -> bool:
        return (
            req_action.get("type") == "REQUEST_GPIO_INPUT"
            and req_action.get("req_type") == "REQ"
        )

    def operator(
        source: Observable[SensorAction],
    ) -> Observable[GpioRequest]:
        return cast(
            Observable[GpioRequest],
            source.pipe(ops.filter(is_gpio_req)),
        )

    return operator
