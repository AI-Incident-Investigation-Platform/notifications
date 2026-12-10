from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter

from src.api.preferences.dto import Preference
from src.api.preferences.schemas import PreferencesRequest
from src.api.preferences.service import PreferencesService
from src.api.security import CurrentUser

router = APIRouter(prefix="/notification-preferences", route_class=DishkaRoute)


@router.get("", response_model=None)
async def get_preferences(
    user: CurrentUser, service: FromDishka[PreferencesService]
) -> dict[str, tuple[Preference, ...]]:
    return {"items": await service.get_preferences(user.user_id)}


@router.put("", response_model=None)
async def put_preferences(
    body: PreferencesRequest, user: CurrentUser, service: FromDishka[PreferencesService]
) -> PreferencesRequest:
    await service.put_preferences(user, tuple(item.to_dto() for item in body.items))
    return body
