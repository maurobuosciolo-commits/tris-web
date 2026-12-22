import asyncio
import json
import os
import random
import string
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import websockets
from websockets.exceptions import ConnectionClosed

LEADERBOARD_FILE = os.environ.get("LEADERBOARD_FILE", "leaderboard_data.json")

WIN_LINES: Tuple[Tuple[int, int, int], ...] = (
    (0, 1, 2), (3, 4, 5), (6, 7, 8),
    (0, 3, 6), (1, 4, 7), (2, 5, 8),
    (0, 4, 8), (2, 4, 6),
)


def is_socket_open(ws) -> bool:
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
    except Exception:
        return False


@dataclass
class ClientInfo:
    ws: object
    player_id: str
    mode: str = "casual"
    rating: int = 1000
    wins: int = 0
    room_id: Optional[str] = None


@dataclass
class MatchRoom:
    room_id: str
    mode: str
    players: List[str]  # [X, O]
    board: List[str] = field(default_factory=lambda: [""] * 9)
    turn: str = "X"
    rematch_votes: set = field(default_factory=set)

    def symbol_of(self, pid: str) -> Optional[str]:
        if len(self.players) > 0 and self.players[0] == pid:
            return "X"
        if len(self.players) > 1 and self.players[1] == pid:
            return "O"
        return None

    def opponent_of(self, pid: str) -> Optional[str]:
        for p in self.players:
            if p != pid:
                return p
        return None


class TrisServer:
    def __init__(self) -> None:
        self.clients: Dict[object, ClientInfo] = {}
        self.by_id: Dict[str, ClientInfo] = {}
        self.queues: Dict[str, List[str]] = {"casual": [], "ranked": []}
        self.rooms: Dict[str, MatchRoom] = {}
        self.persistent_stats: Dict[str, dict] = self._load_persistent_stats()
        self.lock = asyncio.Lock()

    def _load_persistent_stats(self) -> Dict[str, dict]:
        try:
            if os.path.exists(LEADERBOARD_FILE):
                with open(LEADERBOARD_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, dict):
                        return data
        except Exception:
            pass
        return {}

    def _save_persistent_stats(self) -> None:
        try:
            tmp_path = LEADERBOARD_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(self.persistent_stats, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, LEADERBOARD_FILE)
        except Exception:
            pass

    def _touch_persistent_player(self, player_id: str, rating: int = 1000, wins: int = 0) -> dict:
        row = self.persistent_stats.get(player_id)
        if not row:
            row = {"player_id": player_id, "rating": rating, "wins": wins}
            self.persistent_stats[player_id] = row
        return row

    @staticmethod
    def check_winner(board: List[str]) -> Tuple[Optional[str], Optional[List[int]]]:
        for a, b, c in WIN_LINES:
            if board[a] and board[a] == board[b] == board[c]:
                return board[a], [a, b, c]
        if all(cell != "" for cell in board):
            return "draw", None
        return None, None

    def leaderboard(self) -> List[dict]:
        rows = [
            {
                "player_id": pid,
                "wins": int(data.get("wins", 0)),
                "rating": int(data.get("rating", 1000)),
            }
            for pid, data in self.persistent_stats.items()
        ]
        rows.sort(key=lambda x: (-x["rating"], -x["wins"], x["player_id"]))
        return rows[:20]

    async def broadcast_leaderboard(self) -> None:
        msg = {"type": "leaderboard", "entries": self.leaderboard()}
        stale = []
        for ws in list(self.clients.keys()):
            if not await safe_send(ws, msg):
                stale.append(ws)
        for ws in stale:
            await self.cleanup(ws)

    async def cleanup(self, ws) -> None:
        info = self.clients.pop(ws, None)
        if not info:
            return
        self.by_id.pop(info.player_id, None)
        for q in self.queues.values():
            while info.player_id in q:
                q.remove(info.player_id)

        if info.room_id and info.room_id in self.rooms:
            room = self.rooms.pop(info.room_id)
            opp_id = room.opponent_of(info.player_id)
            if opp_id and opp_id in self.by_id:
                opp = self.by_id[opp_id]
                opp.room_id = None
                await safe_send(opp.ws, {"type": "opponent_left", "room_id": room.room_id})

    async def handle_hello(self, ws, msg: dict) -> None:
        pid = str(msg.get("player_id") or "").strip()
        if not pid:
            pid = "USR-" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
        saved = self._touch_persistent_player(pid)
        rating = int(saved.get("rating", 1000))
        wins = int(saved.get("wins", 0))

        info = self.clients.get(ws)
        if info:
            self.by_id.pop(info.player_id, None)
            info.player_id = pid
            info.rating = rating
            info.wins = wins
        else:
            info = ClientInfo(ws=ws, player_id=pid, rating=rating, wins=wins)
            self.clients[ws] = info
        self.by_id[pid] = info
        self._save_persistent_stats()
        await safe_send(ws, {"type": "welcome", "player_id": pid})
        await self.broadcast_leaderboard()

    async def handle_find_match(self, ws, msg: dict) -> None:
        info = self.clients.get(ws)
        if not info:
            await self.handle_hello(ws, msg)
            info = self.clients[ws]

        mode = msg.get("mode") if msg.get("mode") in ("casual", "ranked") else "casual"
        info.mode = mode

        for q in self.queues.values():
            while info.player_id in q:
                q.remove(info.player_id)

        if info.room_id and info.room_id in self.rooms:
            old = self.rooms.pop(info.room_id)
            opp_id = old.opponent_of(info.player_id)
            if opp_id and opp_id in self.by_id:
                self.by_id[opp_id].room_id = None
                await safe_send(self.by_id[opp_id].ws, {"type": "opponent_left", "room_id": old.room_id})
            info.room_id = None

        q = self.queues[mode]
        opp: Optional[ClientInfo] = None
        while q:
            cand_id = q.pop(0)
            if cand_id == info.player_id:
                continue
            cand = self.by_id.get(cand_id)
            if cand and is_socket_open(cand.ws) and cand.room_id is None:
                opp = cand
                break

        if opp is None:
            q.append(info.player_id)
            await safe_send(ws, {"type": "waiting", "mode": mode})
            await self.broadcast_leaderboard()
            return

        room_id = "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
        pair = [info.player_id, opp.player_id]
        random.shuffle(pair)
        room = MatchRoom(room_id=room_id, mode=mode, players=pair)
        self.rooms[room_id] = room
        info.room_id = room_id
        opp.room_id = room_id

        for pid in pair:
            client = self.by_id[pid]
            await safe_send(client.ws, {
                "type": "match_found",
                "room_id": room_id,
                "mode": mode,
                "symbol": room.symbol_of(pid),
                "opponent_id": room.opponent_of(pid),
                "turn": room.turn,
                "board": room.board,
            })
        await self.broadcast_leaderboard()

    async def handle_move(self, ws, msg: dict) -> None:
        info = self.clients.get(ws)
        if not info or not info.room_id:
            return
        room = self.rooms.get(info.room_id)
        if not room:
            return

        idx = msg.get("index")
        if idx is None and "cell" in msg:
            idx = msg.get("cell")
        if not isinstance(idx, int) or not (0 <= idx <= 8):
            return

        sym = room.symbol_of(info.player_id)
        if sym != room.turn or room.board[idx] != "":
            return

        room.board[idx] = sym
        winner, line = self.check_winner(room.board)
        room.turn = "O" if room.turn == "X" else "X"

        payload = {
            "type": "move",
            "room_id": room.room_id,
            "index": idx,
            "symbol": sym,
            "board": room.board,
            "turn": room.turn,
        }
        for pid in room.players:
            c = self.by_id.get(pid)
            if c:
                await safe_send(c.ws, payload)

        if winner is not None:
            if room.mode == "ranked" and winner in ("X", "O"):
                win_pid = room.players[0] if winner == "X" else room.players[1]
                lose_pid = room.players[1] if winner == "X" else room.players[0]
                if win_pid in self.by_id:
                    self.by_id[win_pid].wins += 1
                    self.by_id[win_pid].rating += 25
                    w_row = self._touch_persistent_player(win_pid)
                    w_row["wins"] = self.by_id[win_pid].wins
                    w_row["rating"] = self.by_id[win_pid].rating
                if lose_pid in self.by_id:
                    self.by_id[lose_pid].rating = max(0, self.by_id[lose_pid].rating - 25)
                    l_row = self._touch_persistent_player(lose_pid)
                    l_row["rating"] = self.by_id[lose_pid].rating
                self._save_persistent_stats()

            over = {
                "type": "game_over",
                "room_id": room.room_id,
                "winner": winner,
                "line": line,
                "board": room.board,
            }
            for pid in room.players:
                c = self.by_id.get(pid)
                if c:
                    await safe_send(c.ws, over)
            await self.broadcast_leaderboard()

    async def handle_rematch(self, ws) -> None:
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
                await safe_send(c.ws, {
                    "type": "rematch_start",
                    "room_id": room.room_id,
                    "symbol": room.symbol_of(pid),
                    "turn": room.turn,
                    "board": room.board,
                })

    async def handler(self, ws) -> None:
        async with self.lock:
            default_id = "USR-" + "".join(random.choices(string.ascii_uppercase + string.digits, k=8))
            saved = self._touch_persistent_player(default_id)
            info = ClientInfo(
                ws=ws,
                player_id=default_id,
                rating=int(saved.get("rating", 1000)),
                wins=int(saved.get("wins", 0)),
            )
            self.clients[ws] = info
            self.by_id[default_id] = info
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except Exception:
                    continue
                t = msg.get("type")
                async with self.lock:
                    if t == "hello":
                        await self.handle_hello(ws, msg)
                    elif t == "find_match":
                        await self.handle_find_match(ws, msg)
                    elif t == "move":
                        await self.handle_move(ws, msg)
                    elif t == "rematch":
                        await self.handle_rematch(ws)
                    elif t == "ping":
                        await safe_send(ws, {"type": "pong"})
        except ConnectionClosed:
            pass
        finally:
            async with self.lock:
                await self.cleanup(ws)
                await self.broadcast_leaderboard()


async def main() -> None:
    host = "0.0.0.0"
    port = int(os.environ.get("PORT", "10000"))
    srv = TrisServer()
    async with websockets.serve(srv.handler, host, port, ping_interval=20, ping_timeout=20):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
