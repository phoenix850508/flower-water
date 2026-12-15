import asyncio
from collections.abc import Callable
import logging
from typing import Literal, cast

from gpiozero import InputDevice, OutputDevice
from reactivex import Observable, operators as ops

from flower_water.action_queue.create_queue import DispatchFunc, SendFunc
from flower_water.actions.sensors import SensorAction, gpio_input_reading
from flower_water.type.gpio import GpioOutput, GpioRequest

GpioLevel = Literal["HIGH", "LOW"]
GPIO_OUTPUT_TIMER = 1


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
        self._relays: dict[int, OutputDevice] = {}

    def start(self) -> None:
        self._on_response(self._get_gpio_value)
        self._on_output()

    async def close(self) -> None:
        # 先停掉還在排隊或輸出中的 task（它們的 finally 會把 relay 關掉），再釋放 pin
        tasks = list(self._pending.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for relay in self._relays.values():
            relay.off()
            relay.close()
        self._relays.clear()

    def _get_gpio_value(self, req: GpioRequest) -> GpioLevel:
        gpio_pin: int = req["gpio_pin"]
        relay = self._relays.get(gpio_pin)
        if relay is not None:
            # 這支 pin 已經被當成 relay 輸出佔用，回報輸出狀態，不能再開成輸入
            value = relay.value
        else:
            # 用完馬上 close，不要丟給 __del__ 等 GC 回收
            with InputDevice(gpio_pin) as device:
                value = device.value
        gpio_level: GpioLevel = "HIGH" if value else "LOW"
        logging.info("PIN %d: %s", gpio_pin, gpio_level)
        return gpio_level

    def _on_response(self, read_gpio: Callable[[GpioRequest], GpioLevel]):
        def respond(req: GpioRequest) -> None:
            # 例外一旦傳進 RxPY，整條訂閱會永久中斷，所以要在這裡接住
            try:
                self.dispatch(
                    gpio_input_reading(
                        {
                            "req_id": req["req_id"],
                            "req_type": "RES",
                            "gpio_pin": req["gpio_pin"],
                            "value": read_gpio(req),
                        }
                    )
                )
            except Exception:
                logging.exception("讀取 GPIO 失敗: %r", req)

        self.actions.pipe(_of_gpio_request()).subscribe(on_next=respond)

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
                relay = self._get_relay(pin)
                relay.on()
                logging.info("PIN %d relay on, value=%d", pin, relay.value)
                try:
                    await asyncio.sleep(GPIO_OUTPUT_TIMER)
                finally:
                    relay.off()
                    logging.info("PIN %d relay off, value=%d", pin, relay.value)
        except Exception:
            logging.exception("GPIO 輸出失敗: pin %d", pin)

    def _get_relay(self, pin: int) -> OutputDevice:
        # 每支 pin 只建立一次、重複使用：每次建立再 close 會一直進出 gpiozero 的 _res_lock，
        # 而且 close 時 lgpio 會把 pin 改回沒有上下拉的輸入，兩次澆水之間 relay 輸入腳會浮接
        relay = self._relays.get(pin)
        if relay is None:
            relay = self._relays[pin] = OutputDevice(
                pin, active_high=True, initial_value=False
            )
        return relay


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
