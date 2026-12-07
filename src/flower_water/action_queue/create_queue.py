import asyncio
from collections.abc import Awaitable
from typing import Callable, Literal
from reactivex import Observable
from flower_water.actions.sensors import SensorAction, ActionType, SensorReqAction, SensorResAction
from flower_water.action_queue.request import of_res
from reactivex.subject import Subject
from reactivex import operators as ops

type DispatchFunc = Callable[[SensorAction], None]
type SendFunc = Callable[[SensorReqAction], Awaitable[SensorResAction]]

DEFAULT_SEND_TIMEOUT = 10.0


def create_queue(
    subject: Subject[SensorAction],
):

    def get_dispatcher(types: list[ActionType]) -> DispatchFunc:
        def dispatch(actions: SensorAction) -> None:
            assert (
                actions.get("type") in types
            ), f"{actions.get('type')} 不在 dispatch 白名單"
            asyncio.get_running_loop().call_soon(subject.on_next, actions)

        return dispatch

    def get_action(types: list[ActionType] | None = None) -> Observable[SensorAction]:
        if types is None:
            return subject
        return subject.pipe(ops.filter(lambda a: a.get("type") in types))

    def get_sender(types: list[ActionType]) -> SendFunc:
        async def send(
            req: SensorReqAction, timeout: float = DEFAULT_SEND_TIMEOUT
        ) -> SensorResAction:
            assert req.get("type") in types, f"{req.get('type')} 不在 send 白名單"

            res_future = subject.pipe(of_res(req.get("req_id")), ops.to_future())
            asyncio.get_running_loop().call_soon(subject.on_next, req)

            return await asyncio.wait_for(res_future, timeout)

        return send

    return get_dispatcher, get_action, get_sender
