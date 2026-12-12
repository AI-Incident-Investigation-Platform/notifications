from datetime import datetime
from typing import Annotated

from pydantic import PlainSerializer

type IsoDateTime = Annotated[
    datetime, PlainSerializer(datetime.isoformat, return_type=str, when_used="json")
]
