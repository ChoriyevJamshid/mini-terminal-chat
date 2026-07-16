"""
Общий протокол обмена сообщениями между сервером и клиентом.

Единый источник правды: и `server.py`, и `client.py` импортируют отсюда типы
сообщений и функции (де)сериализации. Формат кадра — одна JSON-строка на
одно текстовое WebSocket-сообщение.

Каждое сообщение — это объект с обязательным полем ``type`` (одно из значений
:class:`MsgType`) и произвольными полями полезной нагрузки.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class MsgType(str, Enum):
    """Типы сообщений протокола.

    Наследуемся от ``str``, чтобы значение сразу было JSON-сериализуемым и
    удобно сравнивалось со строками.
    """

    # --- клиент -> сервер ---
    LOGIN = "login"          # запрос авторизации по имени
    CHAT = "chat"            # сообщение в общий чат
    PRIVATE = "private"      # личное сообщение /pm
    LIST = "list"            # запрос списка пользователей /users

    # --- сервер -> клиент ---
    LOGIN_OK = "login_ok"    # авторизация успешна
    ERROR = "error"          # ошибка (имя занято, неизвестная команда и т.п.)
    SYSTEM = "system"        # системное уведомление (вход/выход и пр.)
    USERS = "users"          # ответ со списком пользователей


# Версия протокола: при несовместимых изменениях увеличиваем и проверяем на
# рукопожатии. Позволяет не ловить загадочные ошибки при разных версиях
# клиента и сервера в сети.
PROTOCOL_VERSION = 1


class ProtocolError(Exception):
    """Некорректный или неразбираемый кадр протокола."""


@dataclass
class Message:
    """Разобранное сообщение протокола.

    :param type: тип сообщения.
    :param data: полезная нагрузка (все поля, кроме ``type``).
    """

    type: MsgType
    data: dict[str, Any] = field(default_factory=dict)

    def get(self, key: str, default: Any = None) -> Any:
        """Удобный доступ к полю полезной нагрузки."""
        return self.data.get(key, default)


def encode(msg_type: MsgType, **payload: Any) -> str:
    """Собрать сообщение в JSON-строку для отправки в сокет.

    >>> encode(MsgType.CHAT, text="hi")
    '{"type": "chat", "text": "hi"}'
    """
    frame: dict[str, Any] = {"type": msg_type.value, **payload}
    return json.dumps(frame, ensure_ascii=False)


def decode(raw: str) -> Message:
    """Разобрать входящую JSON-строку в :class:`Message`.

    :raises ProtocolError: если строка не JSON, не объект или содержит
        неизвестный/отсутствующий ``type``.
    """
    try:
        obj = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as exc:
        raise ProtocolError(f"невалидный JSON: {exc}") from exc

    if not isinstance(obj, dict):
        raise ProtocolError("ожидался JSON-объект")

    raw_type = obj.pop("type", None)
    if raw_type is None:
        raise ProtocolError("отсутствует поле 'type'")

    try:
        msg_type = MsgType(raw_type)
    except ValueError as exc:
        raise ProtocolError(f"неизвестный тип сообщения: {raw_type!r}") from exc

    return Message(type=msg_type, data=obj)


# --- Ограничения (валидация на стороне сервера и подсказки клиенту) ---

MAX_NAME_LEN = 24
MAX_TEXT_LEN = 4000
NAME_ALLOWED = "буквы, цифры, дефис и подчёркивание"


def is_valid_name(name: str) -> bool:
    """Проверить, что имя пользователя допустимо.

    Разрешаем буквы (любой алфавит), цифры, ``-`` и ``_``. Так username из
    русских букв тоже работает, но пробелы и служебные символы отсекаются.
    """
    if not name or len(name) > MAX_NAME_LEN:
        return False
    return all(ch.isalnum() or ch in "-_" for ch in name)
