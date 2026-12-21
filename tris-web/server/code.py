import asyncio
import json
import os
import random
import string
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import websockets
from websockets.exceptions import ConnectionClosed

WIN_LINES: Tuple[Tuple[int, int, int], ...] = (
    (0, 1, 2),
    (3, 4, 5),
    (6, 7, 8),
    (0, 3, 6),
    (1, 4, 7),
    (2, 5, 8),
    (0, 4, 8),
    (2, 4, 6),
)


def is_socket_open(ws) -> bool:
    """Compatibile con websockets 13+/14+ (ServerConnection non ha .open)."""
    if ws is None:
        return False
    state = getattr(ws, "state", None)
    if state is not None:
        return getattr(state, "name", "") == "OPEN"
    closed = getattr(ws, "closed", None)
    if closed is not None:
        return not bool(closed)
    return True


async def safe_send(ws, payload: dict) -> bool:
    if not is_socket_open(ws):
        return False
    try:
        await ws.send(json.dumps(payload))
        return True
    except ConnectionClosed:
        return False
    except Exception:
        return False


@dataclass
class ClientInfo:
    ws: object
    player_id: str
    mode: str = "casual"  # "casual" | "ranked"
    rating: int = 1000
    wins: int = 0
    room_id: Optional[str] = None


@dataclass
class MatchRoom:
    room_id: str
    mode: str
    players: List[str]  # [player_id_x, player_id_o]
    board: List[str] = field(default_factory=lambda: [""] * 9)
    turn: str = "X"
    rematch_votes: set = field(default_factory=set)

    def symbol_of(self, player_id: str) -> Optional[str]:
        if len(self.players) >= 1 and self.players[0] == player_id:
            return "X"
        if len(self.players) >= 2 and self.players[1] == player_id:
            return "O"
        return None

    def opponent_of(self, player_id: str) -> Optional[str]:
        for pid in self.players:
            if pid != player_id:
                return pid
        return None


class TrisServer:
    def __init__(self) -> None:
        self.clients: Dict[object, ClientInfo] = {}
        self.by_id: Dict[str, ClientInfo] = {}
        self.queues: Dict[str, List[str]] = {"casual": [], "ranked": []}
        self.rooms: Dict[str, MatchRoom] = {}
        self.lock = asyncio.Lock()

    @staticmethod
    def _check_winner(board: List[str]) -> Tuple[Optional[str], Optional[List[int]]]:
        for a, b, c in WIN_LINES:
            if board[a] and board[a] == board[b] == board[c]:
                return board[a], [a, b, c]
        if all(cell != "" for cell in board):
            return "draw", None
        return None, None

    def _leaderboard_payload(self) -> List[dict]:
        ranked = sorted(
            (
                {
                    "player_id": c.player_id,
                    "wins": c.wins,
                    "rating": c.rating,
                }
                for c in self.by_id.values()
                if is_socket_open(c.ws)
            ),
            key=lambda x: (-x["rating"], -x["wins"], x["player_id"]),
        )
        return ranked[:20]

    async def broadcast_leaderboard(self) -> None:
        payload = {"type": "leaderboard", "entries": self._leaderboard_payload()}
        stale: List[object] = []

        for ws, info in list(self.clients.items()):
            if not is_socket_open(ws):
                stale.append(ws)
                continue
            ok = await safe_send(ws, payload)
            if not ok:
                stale.append(ws)

        for ws in stale:
            await self._cleanup_client(ws, notify_opponent=True)

    async def _cleanup_client(self, ws, notify_opponent: bool = True) -> None:
        info = self.clients.pop(ws, None)
        if not info:
            return

        self.by_id.pop(info.player_id, None)
        for q in self.queues.values():
            if info.player_id in q:
                q.remove(info.player_id)

        if info.room_id and info.room_id in self.rooms:
            room = self.rooms.pop(info.room_id)
            opp_id = room.opponent_of(info.player_id)
            if opp_id and opp_id in self.by_id:
                opp = self.by_id[opp_id]
                opp.room_id = None
                if notify_opponent:
                    await safe_send(opp.ws, {"type": "opponent_left", "room_id": room.room_id})

    async def handle_hello(self, ws, msg: dict) -> None:
        raw_id = str(msg.get("player_id") or "").strip()
        if not raw_id:
            suffix = "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
            raw_id = f"USR-{suffix}"

        info = self.clients.get(ws)
        if info:
            self.by_id.pop(info.player_id, None)
            info.player_id = raw_id
        else:
            info = ClientInfo(ws=ws, player_id=raw_id)
            self.clients[ws] = info

        self.by_id[raw_id] = info
        await safe_send(ws, {"type": "welcome", "player_id": raw_id})
        await self.broadcast_leaderboard()

    async def handle_find_match(self, ws, msg: dict) -> None:
        info = self.clients.get(ws)
        if not info:
            await self.handle_hello(ws, msg)
            info = self.clients[ws]

        mode = msg.get("mode") if msg.get("mode") in ("casual", "ranked") else "casual"
        info.mode = mode

        # Rimuovi eventuali code precedenti dello stesso giocatore
        for q in self.queues.values():
            while info.player_id in q:
                q.remove(info.player_id)

        # Se era già in una stanza, chiudila in modo pulito
        if info.room_id and info.room_id in self.rooms:
            old_room = self.rooms.pop(info.room_id)
            opp_id = old_room.opponent_of(info.player_id)
            if opp_id and opp_id in self.by_id:
                self.by_id[opp_id].room_id = None
                await safe_send(self.by_id[opp_id].ws, {"type": "opponent_left", "room_id": old_room.room_id})
            info.room_id = None

        queue = self.queues[mode]
        opponent_info: Optional[ClientInfo] = None

        while queue:
            candidate_id = queue.pop(0)
            if candidate_id == info.player_id:
                continue
            candidate = self.by_id.get(candidate_id)
            if candidate and is_socket_open(candidate.ws) and candidate.room_id is None:
                opponent_info = candidate
                break

        if opponent_info is None:
            queue.append(info.player_id)
            await safe_send(ws, {"type": "waiting", "mode": mode})
            await self.broadcast_leaderboard()
            return

        room_id = "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
        # Assegna casualmente X e O
        pair = [info.player_id, opponent_info.player_id]
        random.shuffle(pair)

        room = MatchRoom(room_id=room_id, mode=mode, players=pair)
        self.rooms[room_id] = room
        info.room_id = room_id
        opponent_info.room_id = room_id

        for pid in pair:
            client = self.by_id[pid]
            symbol = room.symbol_of(pid)
            opp_id = room.opponent_of(pid)
            await safe_send(
                client.ws,
                {
                    "type": "match_found",
                    "room_id": room_id,
                    "mode": mode,
                    "symbol": symbol,
                    "opponent_id": opp_id,
                    "turn": room.turn,
                    "board": room.board,
                },
            )
        await self.broadcast_leaderboard()

    async def handle_move(self, ws, msg: dict) -> None:
        info = self.clients.get(ws)
        if not info or not info.room_id:
            return
        room = self.rooms.get(info.room_id)
        if not room:
            return

        index = msg.get("index")
        if not isinstance(index, int) or not (0 <= index <= 8):
            return

        symbol = room.symbol_of(info.player_id)
        if symbol != room.turn or room.board[index] != "":
            return

        room.board[index] = symbol
        winner, line = self._check_winner(room.board)
        room.turn = "O" if room.turn == "X" else "X"

        move_payload = {
            "type": "move",
            "room_id": room.room_id,
            "index": index,
            "symbol": symbol,
            "board": room.board,
            "turn": room.turn,
        }
        for pid in room.players:
            c = self.by_id.get(pid)
            if c:
                await safe_send(c.ws, move_payload)

        if winner is not None:
            if room.mode == "ranked" and winner in ("X", "O"):
                winner_pid = room.players[0] if winner == "X" else room.players[1]
                loser_pid = room.players[1] if winner == "X" else room.players[0]
                if winner_pid in self.by_id:
                    self.by_id[winner_pid].wins += 1
                    self.by_id[winner_pid].rating += 25
                if loser_pid in self.by_id:
                    self.by_id[loser_pid].rating = max(0, self.by_id[loser_pid].rating - 15)

            game_over_payload = {
                "type": "game_over",
                "room_id": room.room_id,
                "winner": winner,
                "line": line,
                "board": room.board,
            }
            for pid in room.players:
                c = self.by_id.get(pid)
                if c:
                    await safe_send(c.ws, game_over_payload)
            await self.broadcast_leaderboard()

    async def handle_rematch(self, ws, msg: dict) -> None:
        info = self.clients.get(ws)
        if not info or not info.room_id:
            return
        room = self.rooms.get(info.room_id)
        if not room:
            return

        room.rematch_votes.add(info.player_id)
        if len(room.rematch_votes) < 2:
            opp_id = room.opponent_of(info.player_id)
            if opp_id and opp_id in self.by_id:
                await safe_send(self.by_id[opp_id].ws, {"type": "rematch_requested"})
            return

        room.board = [""] * 9
        room.turn = "X"
        room.rematch_votes.clear()
        room.players.reverse()

        for pid in room.players:
            c = self.by_id.get(pid)
            if c:
                await safe_send(
                    c.ws,
                    {
                        "type": "rematch_start",
                        "room_id": room.room_id,
                        "symbol": room.symbol_of(pid),
                        "turn": room.turn,
                        "board": room.board,
                    },
                )

    async def handler(self, ws) -> None:
        async with self.lock:
            default_id = f"USR-{''.join(random.choices(string.ascii_uppercase + string.digits, k=8))}"
            info = ClientInfo(ws=ws, player_id=default_id)
            self.clients[ws] = info
            self.by_id[default_id] = info

        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    await safe_send(ws, {"type": "error", "message": "Invalid JSON"})
                    continue

                msg_type = msg.get("type")
                async with self.lock:
                    if msg_type == "hello":
                        await self.handle_hello(ws, msg)
                    elif msg_type == "find_match":
                        await self.handle_find_match(ws, msg)
                    elif msg_type == "move":
                        await self.handle_move(ws, msg)
                    elif msg_type == "rematch":
                        await self.handle_rematch(ws, msg)
                    elif msg_type == "ping":
                        await safe_send(ws, {"type": "pong"})
        except ConnectionClosed:
            pass
        finally:
            async with self.lock:
                await self._cleanup_client(ws, notify_opponent=True)
                await self.broadcast_leaderboard()


async def main() -> None:
    host = "0.0.0.0"
    port = int(os.environ.get("PORT", "10000"))
    server = TrisServer()

    async with websockets.serve(
        server.handler,
        host,
        port,
        ping_interval=20,
        ping_timeout=20,
        max_size=2**20,
    ):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
