import asyncio
from collections.abc import Callable
import logging
from typing import Literal, cast

from gpiozero import DigitalInputDevice
from reactivex import Observable, operators as ops

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc
from flower_water.actions.sensors import SensorAction, gpio_input_reading
from flower_water.type.gpio import GpioOutput, GpioRequest

from gpiozero import OutputDevice

GpioLevel = Literal["HIGH", "LOW"]
GPIO_OUTPUT_TIMER = 7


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
        self._output_lock = asyncio.Lock()
        self._pending: dict[int, asyncio.Task[None]] = {}

    def start(self) -> None:
        self._on_response(self._get_gpio_value)
        self._on_output()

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

    def _on_output(self):
        self.actions.pipe(_of_gpio_output()).subscribe(on_next=self._output_gpio)

    def _output_gpio(self, gpio_output: GpioOutput) -> None:
        pin = gpio_output["gpio_pin"]
        if pin in self._pending:  # 已在排隊或澆水中，不重複排
            logging.info("PIN %d 已在排隊或輸出中，略過", pin)
            return
        task = asyncio.create_task(self._run_output(pin))
        self._pending[pin] = task
        task.add_done_callback(lambda _: self._pending.pop(pin, None))

    async def _run_output(self, pin: int) -> None:
        try:
            async with self._output_lock:  # 一次只開一個 output
                with OutputDevice(pin, active_high=True, initial_value=False) as relay:
                    relay.on()
                    try:
                        await asyncio.sleep(GPIO_OUTPUT_TIMER)
                    finally:
                        relay.off()
        except Exception:
            logging.exception("GPIO 輸出失敗: pin %d", pin)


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


def _of_gpio_output() -> Callable[[Observable[SensorAction]], Observable[GpioOutput]]:
    def is_gpio_output(action: SensorAction) -> bool:
        return action.get("type") == "GPIO_OUTPUT"

    def operator(source: Observable[SensorAction]) -> Observable[GpioOutput]:
        return cast(Observable[GpioOutput], source.pipe(ops.filter(is_gpio_output)))

    return operator
