from typing import Literal, TypedDict


class ResponseError(TypedDict):
    """任何 request 處理失敗時的回應，用 req_id 對回原本的 request。"""

    type: str
    req_id: int | None
    req_type: Literal["RES"]
    error: str
