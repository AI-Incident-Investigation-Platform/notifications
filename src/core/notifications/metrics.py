from prometheus_client import Histogram

EVENT_DURATION = Histogram(
    "notifications_event_duration_seconds",
    "Время обработки сообщения до commit или ошибки, включая чтение состава проекта",
    ["outcome"],
)
RECIPIENT_LOOKUP = Histogram(
    "notifications_recipient_lookup_seconds",
    "Время запроса состава проекта, включая получение служебного токена",
)
FANOUT_SIZE = Histogram(
    "notifications_fanout_recipients",
    "Число адресатов события до применения настроек каналов",
    buckets=(0, 1, 5, 10, 25, 50, 100, 250, 500, 1000),
)
