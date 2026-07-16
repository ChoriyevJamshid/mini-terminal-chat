"""
Асинхронный терминальный клиент чата.

Запуск:
    python client.py --name Alice --host 192.168.1.42 --port 8765

Команды в чате:
    /pm <имя> <текст>   — личное сообщение
    /users              — список пользователей онлайн
    /help               — справка
    /quit               — выйти

Любой текст без ведущего «/» отправляется в общий чат.

Клиент запускает две конкурирующие корутины: одна читает входящие кадры из
сокета и печатает их, вторая читает строки из stdin и отправляет их серверу.
Первая же завершившаяся (разрыв соединения или /quit) останавливает клиент.
"""

from __future__ import annotations

import argparse
import asyncio
import sys

import colorama
import websockets
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

import protocol
from protocol import Message, MsgType


# --------------------------------------------------------------------------- #
# Оформление вывода (ANSI)
# --------------------------------------------------------------------------- #

class C:
    """ANSI-коды цветов. Отключаются, если вывод не в терминал."""

    RESET = "\033[0m"
    DIM = "\033[2m"
    BOLD = "\033[1m"
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    BLUE = "\033[34m"
    MAGENTA = "\033[35m"
    CYAN = "\033[36m"
    GREY = "\033[90m"


if not sys.stdout.isatty():  # пайп/редирект — убираем управляющие коды
    for _attr in list(vars(C)):
        if not _attr.startswith("_") and _attr.isupper():
            setattr(C, _attr, "")

PROMPT = f"{C.GREEN}›{C.RESET} "


def _clear_line() -> None:
    """Стереть текущую строку ввода, чтобы аккуратно вставить сообщение."""
    sys.stdout.write("\r\033[K")


def show(line: str) -> None:
    """Напечатать строку над строкой ввода и заново отрисовать промпт.

    Так входящие сообщения не «разрывают» то, что пользователь набирает.
    """
    _clear_line()
    print(line)
    sys.stdout.write(PROMPT)
    sys.stdout.flush()


def _stamp(ts: str | None) -> str:
    return f"{C.GREY}[{ts}]{C.RESET} " if ts else ""


# --------------------------------------------------------------------------- #
# Клиент
# --------------------------------------------------------------------------- #

class ChatClient:
    def __init__(self, name: str, host: str, port: int) -> None:
        self.name = name
        self.uri = f"ws://{host}:{port}"
        self._ws: websockets.ClientConnection | None = None
        self._closing = False

    async def run(self) -> None:
        try:
            async with connect(self.uri) as ws:
                self._ws = ws
                if not await self._login(ws):
                    return

                # Две задачи-«гонки»: чтение сокета и чтение клавиатуры.
                receiver = asyncio.create_task(self._recv_loop(ws))
                sender = asyncio.create_task(self._input_loop(ws))
                done, pending = await asyncio.wait(
                    {receiver, sender}, return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
                # Пробросить исключение из завершившейся задачи, если было.
                for task in done:
                    with_exc = task.exception()
                    if with_exc and not isinstance(with_exc, ConnectionClosed):
                        raise with_exc
        except (OSError, ConnectionClosed) as exc:
            print(f"{C.RED}Не удалось подключиться к {self.uri}: {exc}{C.RESET}")

    async def _login(self, ws: websockets.ClientConnection) -> bool:
        """Отправить LOGIN и дождаться ответа сервера.

        При «имя занято» просим ввести другое имя и повторяем.
        """
        name = self.name
        while True:
            await ws.send(protocol.encode(MsgType.LOGIN, name=name))
            reply = protocol.decode(await ws.recv())

            if reply.type is MsgType.LOGIN_OK:
                self.name = reply.get("name", name)
                self._print_welcome(reply.get("users", []))
                return True

            if reply.type is MsgType.ERROR:
                print(f"{C.RED}✗ {reply.get('reason')}{C.RESET}")
                try:
                    name = input(f"{C.YELLOW}Введите другое имя: {C.RESET}").strip()
                except (EOFError, KeyboardInterrupt):
                    return False
                if not name:
                    return False
                continue

            print(f"{C.RED}Неожиданный ответ сервера при входе.{C.RESET}")
            return False

    def _print_welcome(self, users: list[str]) -> None:
        print(f"{C.CYAN}{C.BOLD}╭─ Терминальный чат ─────────────────────╮{C.RESET}")
        print(f"{C.CYAN}│{C.RESET} Вы вошли как {C.BOLD}{self.name}{C.RESET}")
        others = [u for u in users if u != self.name]
        if others:
            print(f"{C.CYAN}│{C.RESET} Уже онлайн: {C.GREEN}{', '.join(others)}{C.RESET}")
        else:
            print(f"{C.CYAN}│{C.RESET} Сейчас вы единственный в чате")
        print(f"{C.CYAN}│{C.RESET} Наберите {C.BOLD}/help{C.RESET} для списка команд")
        print(f"{C.CYAN}╰────────────────────────────────────────╯{C.RESET}")
        sys.stdout.write(PROMPT)
        sys.stdout.flush()

    # ----------------------------- приём ------------------------------- #

    async def _recv_loop(self, ws: websockets.ClientConnection) -> None:
        try:
            async for raw in ws:
                try:
                    msg = protocol.decode(raw)
                except protocol.ProtocolError:
                    continue
                self._render(msg)
        except ConnectionClosed:
            pass
        finally:
            if not self._closing:
                show(f"{C.RED}✗ соединение с сервером потеряно{C.RESET}")

    def _render(self, msg: Message) -> None:
        """Красиво отобразить входящее сообщение по его типу."""
        if msg.type is MsgType.CHAT:
            show(
                f"{_stamp(msg.get('ts'))}"
                f"{C.BOLD}{C.BLUE}{msg.get('sender')}{C.RESET}: {msg.get('text')}"
            )
        elif msg.type is MsgType.PRIVATE:
            self._render_private(msg)
        elif msg.type is MsgType.SYSTEM:
            show(f"{_stamp(msg.get('ts'))}{C.YELLOW}※ {msg.get('text')}{C.RESET}")
        elif msg.type is MsgType.USERS:
            users = msg.get("users", [])
            show(
                f"{C.CYAN}Онлайн ({len(users)}):{C.RESET} "
                f"{C.GREEN}{', '.join(users)}{C.RESET}"
            )
        elif msg.type is MsgType.ERROR:
            show(f"{C.RED}✗ {msg.get('reason')}{C.RESET}")

    def _render_private(self, msg: Message) -> None:
        peer = msg.get("peer")
        text = msg.get("text")
        stamp = _stamp(msg.get("ts"))
        if msg.get("direction") == "out":  # эхо своего сообщения
            show(f"{stamp}{C.MAGENTA}[вы → {peer}]{C.RESET} {text}")
        else:  # входящая личка
            show(f"{stamp}{C.MAGENTA}[{peer} → вам]{C.RESET} {text}")

    # ---------------------------- отправка ----------------------------- #

    async def _input_loop(self, ws: websockets.ClientConnection) -> None:
        """Читать строки из stdin в отдельном потоке и слать серверу."""
        while True:
            try:
                # input() блокирующий — выносим в пул потоков, чтобы не
                # блокировать цикл событий и _recv_loop.
                line = await asyncio.to_thread(sys.stdin.readline)
            except (EOFError, KeyboardInterrupt):
                break
            if line == "":  # EOF (Ctrl+D)
                break

            line = line.strip()
            if not line:
                sys.stdout.write(PROMPT)
                sys.stdout.flush()
                continue

            if await self._handle_line(ws, line):
                break  # команда попросила выйти

    async def _handle_line(
        self, ws: websockets.ClientConnection, line: str
    ) -> bool:
        """Обработать одну введённую строку. Вернуть True, если нужно выйти."""
        if not line.startswith("/"):
            await ws.send(protocol.encode(MsgType.CHAT, text=line))
            sys.stdout.write(PROMPT)
            sys.stdout.flush()
            return False

        cmd, _, rest = line[1:].partition(" ")
        cmd = cmd.lower()

        if cmd in ("quit", "exit"):
            self._closing = True
            await ws.close()
            print(f"{C.GREY}Выход…{C.RESET}")
            return True

        if cmd == "help":
            self._print_help()
        elif cmd == "users":
            await ws.send(protocol.encode(MsgType.LIST))
        elif cmd in ("pm", "w", "msg"):
            target, _, text = rest.strip().partition(" ")
            if not target or not text.strip():
                show(f"{C.RED}формат: /pm <имя> <сообщение>{C.RESET}")
            else:
                await ws.send(
                    protocol.encode(
                        MsgType.PRIVATE, to=target, text=text.strip()
                    )
                )
        else:
            show(f"{C.RED}неизвестная команда /{cmd} — см. /help{C.RESET}")

        sys.stdout.write(PROMPT)
        sys.stdout.flush()
        return False

    @staticmethod
    def _print_help() -> None:
        show(
            f"{C.BOLD}Команды:{C.RESET}\n"
            f"  {C.CYAN}/pm <имя> <текст>{C.RESET}  — личное сообщение\n"
            f"  {C.CYAN}/users{C.RESET}             — кто онлайн\n"
            f"  {C.CYAN}/help{C.RESET}              — эта справка\n"
            f"  {C.CYAN}/quit{C.RESET}              — выйти\n"
            f"  {C.GREY}любой другой текст — в общий чат{C.RESET}"
        )


def main() -> None:
    colorama.init()
    parser = argparse.ArgumentParser(description="Терминальный чат — клиент")
    parser.add_argument("--name", help="ваше имя (иначе спросим)")
    parser.add_argument(
        "--host", default="127.0.0.1", help="адрес сервера (по умолчанию localhost)"
    )
    parser.add_argument(
        "--port", type=int, default=8765, help="порт сервера (по умолчанию 8765)"
    )
    args = parser.parse_args()

    name = args.name
    while not name:
        try:
            name = input("Ваше имя: ").strip()
        except (EOFError, KeyboardInterrupt):
            return

    try:
        asyncio.run(ChatClient(name, args.host, args.port).run())
    except KeyboardInterrupt:
        print(f"\n{C.GREY}Выход…{C.RESET}")


if __name__ == "__main__":
    main()
