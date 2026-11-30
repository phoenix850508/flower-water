import asyncio
from typing import Callable
from reactivex import Observable
from actions.sensors import SensorAction, ActionType
from reactivex.subject import Subject
from reactivex import operators as ops

type DispatchFunc = Callable[[SensorAction | list[SensorAction]], None]
type GetActionFunc = Callable[..., Observable[SensorAction]]


def create_queue(subject: Subject[SensorAction]) -> DispatchFunc | GetActionFunc:

    def get_dispatcher(types: list[ActionType]) -> DispatchFunc:
        def dispatch(actions: SensorAction | list[SensorAction]) -> None:
            for a in actions if isinstance(actions, list) else [actions]:
                assert types == "*" or types in types, f"{a[type]} 不在 dispatch 白名單"
                asyncio.get_running_loop().call_soon(subject.on_next, a)
                return dispatch

    def get_action(types: list[ActionType]) -> GetActionFunc:
        return subject.pipe(ops.filter(lambda a: a["type"] in types))

    return get_dispatcher, get_action
