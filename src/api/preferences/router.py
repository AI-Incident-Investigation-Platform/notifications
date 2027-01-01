from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter

from src.api.preferences.schemas import PreferencesRequest, PreferencesResponse
from src.api.preferences.service import PreferencesService
from src.api.security import CurrentUser

router = APIRouter(prefix="/notification-preferences", route_class=DishkaRoute)


@router.get("")
async def get_preferences(
    user: CurrentUser, service: FromDishka[PreferencesService]
) -> PreferencesResponse:
    items = await service.get_preferences(user)
    return PreferencesResponse.model_validate({"items": items}, from_attributes=True)


@router.patch("", status_code=204)
async def patch_preferences(
    body: PreferencesRequest, user: CurrentUser, service: FromDishka[PreferencesService]
) -> None:
    await service.patch_preferences(user, tuple(item.to_dto() for item in body.items))
