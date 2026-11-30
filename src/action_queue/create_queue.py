import asyncio
from collections.abc import Awaitable
from typing import Callable, Literal
from reactivex import Observable
from actions.sensors import SensorAction, ActionType, SensorReqAction, SensorResAction
from action_queue.request import of_res
from reactivex.subject import Subject
from reactivex import operators as ops

type DispatchFunc = Callable[[list[SensorAction]], None]
type SendFunc = Callable[[SensorReqAction], Awaitable[SensorResAction]]

DEFAULT_SEND_TIMEOUT = 10.0


def create_queue(
    subject: Subject[SensorAction],
):

    def get_dispatcher(types: list[ActionType]) -> DispatchFunc:
        def dispatch(actions: list[SensorAction]) -> None:
            for a in actions:
                assert a["type"] in types, f"{a['type']} 不在 dispatch 白名單"
                asyncio.get_running_loop().call_soon(subject.on_next, a)

        return dispatch

    def get_action(types: list[ActionType] | None = None) -> Observable[SensorAction]:
        if types is None:
            return subject
        return subject.pipe(ops.filter(lambda a: a["type"] in types))

    def get_sender(types: list[ActionType]) -> SendFunc:
        async def send(
            req: SensorReqAction, timeout: float = DEFAULT_SEND_TIMEOUT
        ) -> SensorResAction:
            assert req["type"] in types, f"{req['type']} 不在 send 白名單"

            res_future = subject.pipe(of_res(req["req_id"]), ops.to_future())
            asyncio.get_running_loop().call_soon(subject.on_next, req)

            return await asyncio.wait_for(res_future, timeout)

        return send

    return get_dispatcher, get_action, get_sender
