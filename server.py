"""
Асинхронный WebSocket-сервер терминального чата.

Возможности:
  * несколько клиентов одновременно;
  * авторизация по имени с проверкой уникальности;
  * общий чат (broadcast);
  * личные сообщения (/pm через тип PRIVATE);
  * список пользователей (/users через тип LIST);
  * системные уведомления о входе/выходе.

Запуск:
    python server.py [--host 0.0.0.0] [--port 8765]

Чтобы работало между компьютерами в одной Wi-Fi сети, сервер по умолчанию
слушает 0.0.0.0 (все интерфейсы). Клиенты подключаются по локальному IP
сервера, например: python client.py --host 192.168.1.42
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime

import websockets
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

import protocol
from protocol import Message, MsgType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("chat.server")


@dataclass
class Client:
    """Подключённый и авторизованный пользователь."""

    name: str
    ws: ServerConnection
    connected_at: datetime = field(default_factory=datetime.now)

    async def send(self, msg_type: MsgType, **payload) -> None:
        """Отправить кадр клиенту, молча игнорируя закрытое соединение.

        Отправку конкретному клиенту не должно ронять весь сервер, поэтому
        разрыв соединения здесь не пробрасывается — отключение обработается
        в основном цикле этого клиента.
        """
        try:
            await self.ws.send(protocol.encode(msg_type, **payload))
        except ConnectionClosed:
            pass


class ChatServer:
    """Состояние сервера и вся бизнес-логика чата.

    Реестр клиентов хранится в словаре ``name -> Client``. asyncio
    однопоточный и кооперативный, поэтому явные блокировки вокруг словаря не
    нужны: между ``await`` нас никто не прервёт.
    """

    def __init__(self) -> None:
        self._clients: dict[str, Client] = {}

    # ------------------------------------------------------------------ #
    # Управление подключениями
    # ------------------------------------------------------------------ #

    async def handle(self, ws: ServerConnection) -> None:
        """Точка входа для каждого нового соединения.

        Сначала выполняем рукопожатие/логин, затем — основной цикл приёма
        сообщений. В ``finally`` гарантированно удаляем клиента из реестра.
        """
        peer = ws.remote_address
        log.info("новое соединение: %s", peer)

        client = await self._authenticate(ws)
        if client is None:
            log.info("соединение %s закрыто без входа", peer)
            return

        self._clients[client.name] = client
        log.info("вход: %s (%s), онлайн: %d", client.name, peer, len(self._clients))
        # Исключаем самого вошедшего: своё уведомление о входе он видеть не должен.
        await self._broadcast_system(
            f"{client.name} присоединился к чату", exclude=client.name
        )

        try:
            await self._serve_client(client)
        finally:
            # Удаляем именно этот объект: если имя уже переиспользовано новым
            # подключением, чужую запись не трогаем.
            if self._clients.get(client.name) is client:
                del self._clients[client.name]
            log.info("выход: %s, онлайн: %d", client.name, len(self._clients))
            await self._broadcast_system(f"{client.name} покинул чат")

    async def _authenticate(self, ws: ServerConnection) -> Client | None:
        """Провести логин по имени. Вернуть :class:`Client` или ``None``.

        Клиент может присылать LOGIN несколько раз (например, после ошибки
        «имя занято»), пока не пройдёт успешно или не отключится.
        """
        async for raw in ws:
            try:
                msg = protocol.decode(raw)
            except protocol.ProtocolError as exc:
                await self._send(ws, MsgType.ERROR, reason=str(exc))
                continue

            if msg.type is not MsgType.LOGIN:
                await self._send(
                    ws, MsgType.ERROR, reason="сначала выполните вход (login)"
                )
                continue

            name = (msg.get("name") or "").strip()

            if not protocol.is_valid_name(name):
                await self._send(
                    ws,
                    MsgType.ERROR,
                    reason=(
                        f"недопустимое имя: до {protocol.MAX_NAME_LEN} символов, "
                        f"разрешены {protocol.NAME_ALLOWED}"
                    ),
                )
                continue

            if name in self._clients:
                await self._send(
                    ws, MsgType.ERROR, reason=f"имя «{name}» уже занято"
                )
                continue

            client = Client(name=name, ws=ws)
            await client.send(
                MsgType.LOGIN_OK,
                name=name,
                users=sorted(self._clients),  # кто уже онлайн
            )
            return client

        # Итератор завершился => соединение закрыто до успешного входа.
        return None

    async def _serve_client(self, client: Client) -> None:
        """Основной цикл: читаем сообщения авторизованного клиента."""
        async for raw in client.ws:
            try:
                msg = protocol.decode(raw)
            except protocol.ProtocolError as exc:
                await client.send(MsgType.ERROR, reason=str(exc))
                continue

            await self._dispatch(client, msg)

    # ------------------------------------------------------------------ #
    # Диспетчеризация команд
    # ------------------------------------------------------------------ #

    async def _dispatch(self, client: Client, msg: Message) -> None:
        """Направить сообщение в нужный обработчик по его типу."""
        if msg.type is MsgType.CHAT:
            await self._handle_chat(client, msg)
        elif msg.type is MsgType.PRIVATE:
            await self._handle_private(client, msg)
        elif msg.type is MsgType.LIST:
            await self._handle_list(client)
        else:
            await client.send(
                MsgType.ERROR,
                reason=f"недопустимое сообщение типа {msg.type.value!r}",
            )

    async def _handle_chat(self, client: Client, msg: Message) -> None:
        """Ретранслировать сообщение в общий чат всем, кроме отправителя."""
        text = (msg.get("text") or "").strip()
        if not text:
            return
        if len(text) > protocol.MAX_TEXT_LEN:
            await client.send(MsgType.ERROR, reason="сообщение слишком длинное")
            return

        ts = _now()
        await self._broadcast(
            MsgType.CHAT,
            exclude=client.name,
            sender=client.name,
            text=text,
            ts=ts,
        )

    async def _handle_private(self, client: Client, msg: Message) -> None:
        """Доставить личное сообщение конкретному пользователю."""
        target_name = (msg.get("to") or "").strip()
        text = (msg.get("text") or "").strip()

        if not target_name or not text:
            await client.send(
                MsgType.ERROR, reason="формат: /pm <имя> <сообщение>"
            )
            return

        if target_name == client.name:
            await client.send(MsgType.ERROR, reason="нельзя писать самому себе")
            return

        target = self._clients.get(target_name)
        if target is None:
            await client.send(
                MsgType.ERROR, reason=f"пользователь «{target_name}» не в сети"
            )
            return

        ts = _now()
        # Получателю — входящая личка.
        await target.send(
            MsgType.PRIVATE,
            direction="in",
            peer=client.name,
            text=text,
            ts=ts,
        )
        # Отправителю — эхо-подтверждение, чтобы видел, что доставлено.
        await client.send(
            MsgType.PRIVATE,
            direction="out",
            peer=target_name,
            text=text,
            ts=ts,
        )

    async def _handle_list(self, client: Client) -> None:
        """Отправить клиенту актуальный список пользователей онлайн."""
        await client.send(MsgType.USERS, users=sorted(self._clients))

    # ------------------------------------------------------------------ #
    # Рассылки
    # ------------------------------------------------------------------ #

    async def _broadcast(
        self, msg_type: MsgType, *, exclude: str | None = None, **payload
    ) -> None:
        """Разослать сообщение всем клиентам (кроме ``exclude``) параллельно."""
        targets = [
            c for name, c in self._clients.items() if name != exclude
        ]
        if targets:
            await asyncio.gather(
                *(c.send(msg_type, **payload) for c in targets)
            )

    async def _broadcast_system(
        self, text: str, *, exclude: str | None = None
    ) -> None:
        """Отправить системное уведомление всем, кроме ``exclude``."""
        await self._broadcast(MsgType.SYSTEM, exclude=exclude, text=text, ts=_now())

    @staticmethod
    async def _send(ws: ServerConnection, msg_type: MsgType, **payload) -> None:
        """Отправить кадр в «сырой» сокет (до создания объекта Client)."""
        try:
            await ws.send(protocol.encode(msg_type, **payload))
        except ConnectionClosed:
            pass


def _now() -> str:
    """Метка времени HH:MM:SS для отображения в клиенте."""
    return datetime.now().strftime("%H:%M:%S")


async def _amain(host: str, port: int) -> None:
    server = ChatServer()
    async with serve(server.handle, host, port):
        log.info("сервер слушает ws://%s:%d (Ctrl+C для остановки)", host, port)
        await asyncio.Future()  # работаем вечно, пока не прервут


def main() -> None:
    parser = argparse.ArgumentParser(description="Терминальный чат — сервер")
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="интерфейс для прослушивания (по умолчанию 0.0.0.0 — все)",
    )
    parser.add_argument(
        "--port", type=int, default=8765, help="TCP-порт (по умолчанию 8765)"
    )
    args = parser.parse_args()

    try:
        asyncio.run(_amain(args.host, args.port))
    except KeyboardInterrupt:
        log.info("остановлено пользователем")


if __name__ == "__main__":
    main()
