from pathlib import Path
from urllib.parse import quote

from pydantic import BaseModel, Field
from pydantic_settings import (
    BaseSettings,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    TomlConfigSettingsSource,
)

BASE_DIR = Path(__file__).resolve().parents[3]
TOML_SETTINGS_PATH = BASE_DIR / "config.toml"

PATHS_SOURCES: list[tuple[Path, type[PydanticBaseSettingsSource]]] = [
    (TOML_SETTINGS_PATH, TomlConfigSettingsSource),
]


class Service(BaseModel):
    name: str = "notifications"
    # тег образа, его подставляет сборка; на хосте — dev
    version: str = "dev"
    port: int = 8010
    bind_host: str = "0.0.0.0"
    allowed_origins: frozenset[str] = frozenset({"http://localhost", "https://localhost"})
    http_timeout: float = Field(default=5, gt=0)
    worker_shutdown_timeout: float = Field(default=10, gt=0)
    worker_cancel_timeout: float = Field(default=2, gt=0)
    delivery_poll_interval: float = Field(default=1, gt=0)


class Database(BaseModel):
    postgres_host: str = ""
    postgres_port: int = 5432
    postgres_db: str = "notifications"
    postgres_username: str = ""
    postgres_password: str = ""
    pool_size: int = Field(default=3, ge=1)
    max_overflow: int = Field(default=0, ge=0)
    pool_timeout: float = Field(default=0.5, gt=0)

    @property
    def async_database_url(self) -> str:
        user = quote(self.postgres_username, safe="")
        password = quote(self.postgres_password, safe="")
        return f"postgresql+asyncpg://{user}:{password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"


class Cache(BaseModel):
    host: str = ""
    port: int = 6379
    password: str = ""
    db: int = 0
    key_prefix: str = "notifications:"

    @property
    def url(self) -> str:
        if not self.password:
            return f"redis://{self.host}:{self.port}/{self.db}"
        password = quote(self.password, safe="")
        return f"redis://:{password}@{self.host}:{self.port}/{self.db}"


class Rabbitmq(BaseModel):
    url: str = ""


class Auth(BaseModel):
    url: str = "http://auth.apps:8001"
    audience: str = "aiip"
    client_id: str = "notifications"
    client_secret: str = ""


class Projects(BaseModel):
    url: str = "http://projects.apps:8003"


class Telegram(BaseModel):
    # секрет проверки подписи вебхуков и токен бота для отправки;
    # бот без токена — только шаблоны уведомлений
    webhook_secret: str = ""
    bot_token: str = ""
    bot_url: str = "https://t.me/aiip_bot"
    api_url: str = "https://api.telegram.org"
    send_timeout: float = 5.0
    webhook_timeout: float = 5.0
    allowed_hosts: str = ""

    @property
    def webhook_hosts(self) -> set[str]:
        return {host.strip().lower() for host in self.allowed_hosts.split(",") if host.strip()}


class Logging(BaseModel):
    level: str = "INFO"


class Tracing(BaseModel):
    enabled: bool = False
    otlp_endpoint: str = ""


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        toml_file=TOML_SETTINGS_PATH,
        env_nested_delimiter="__",
    )

    service: Service = Service()
    database: Database = Database()
    cache: Cache = Cache()
    rabbitmq: Rabbitmq = Rabbitmq()
    auth: Auth = Auth()
    projects: Projects = Projects()
    telegram: Telegram = Telegram()
    logging: Logging = Logging()
    tracing: Tracing = Tracing()

    def check_required(self) -> None:
        required = {
            "database.postgres_host": self.database.postgres_host,
            "database.postgres_username": self.database.postgres_username,
            "database.postgres_password": self.database.postgres_password,
            "cache.host": self.cache.host,
            "rabbitmq.url": self.rabbitmq.url,
            "auth.client_secret": self.auth.client_secret,
        }
        if self.tracing.enabled:
            required["tracing.otlp_endpoint"] = self.tracing.otlp_endpoint
        if missing := [key for key, value in required.items() if not value]:
            raise ValueError(f"Не заполнены настройки: {', '.join(missing)}")

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # переменные окружения перебивают config.toml: так хостовой запуск
        # переопределяет адреса кластера, не трогая сам файл
        active_sources = [method(settings_cls) for path, method in PATHS_SOURCES if path.exists()]
        return (EnvSettingsSource(settings_cls), *active_sources)


cfg = Config()  # type: ignore[call-arg]
