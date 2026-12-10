from typing import Annotated, get_args, get_origin, get_type_hints

import pytest
from dishka import DependencyKey, FromComponent
from dishka.entities.component import DEFAULT_COMPONENT
from dishka.registry import Registry
from fastapi.routing import APIRoute, iter_route_contexts

from src.main import app, container


def is_registered(dependency: object) -> bool:
    key = DependencyKey(dependency, DEFAULT_COMPONENT)
    registry: Registry | None = container.registry
    while registry is not None:
        if registry.get_factory(key) is not None:
            return True
        registry = registry.child_registry
    return False


def requested_dependencies(route: APIRoute) -> list[object]:
    marker = type(FromComponent())
    # Dishka strips injection markers from the endpoint signature FastAPI sees.
    endpoint = getattr(route.endpoint, "__dishka_orig_func__", route.endpoint)
    return [
        get_args(hint)[0]
        for hint in get_type_hints(endpoint, include_extras=True).values()
        if get_origin(hint) is Annotated
        and any(isinstance(meta, marker) for meta in get_args(hint)[1:])
    ]


@pytest.mark.case(id="ARCH-DI-001")
def test_every_route_dependency_is_registered_in_container() -> None:
    requested = [
        (route.path, dependency)
        for context in iter_route_contexts(app.routes)
        if isinstance(route := context.original_route, APIRoute)
        for dependency in requested_dependencies(route)
    ]

    assert requested
    assert [
        f"{path}: {dependency}" for path, dependency in requested if not is_registered(dependency)
    ] == []
