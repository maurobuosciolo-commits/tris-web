import asyncio
import json
import os
import re
import uuid
import websockets

RANK_TIERS = [
    (0, "Bronzo I"),
    (1, "Bronzo II"),
    (2, "Argento I"),
    (3, "Argento II"),
    (4, "Oro I"),
    (5, "Oro II"),
    (6, "Platino"),
    (7, "Diamante"),
    (8, "Maestro"),
    (9, "Gran Maestro"),
    (10, "Leggenda (100%)"),
]

WIN_LINES = [
    (0, 1, 2), (3, 4, 5), (6, 7, 8),
    (0, 3, 6), (1, 4, 7), (2, 5, 8),
    (0, 4, 8), (2, 4, 6),
]

ID_RE = re.compile(r"^USR-[A-Z0-9]{6,16}$")


def rank_for_streak(streak: int) -> str:
    streak = max(0, min(10, int(streak)))
    current = RANK_TIERS[0][1]
    for threshold, name in RANK_TIERS:
        if streak >= threshold:
            current = name
    return current


def check_winner(board, symbol):
    for a, b, c in WIN_LINES:
        if board[a] == symbol and board[b] == symbol and board[c] == symbol:
            return (a, b, c)
    return None


class TrisServer:
    def __init__(self):
        self.clients = {}  # ws -> player_state
        self.queues = {"online": [], "ranked": []}
        self.rooms = {}  # room_id -> room_state
        self.leaderboard = {}  # user_id -> {"id": ..., "streak": ..., "rank": ...}

    def top_leaderboard(self, limit=10):
        items = list(self.leaderboard.values())
        items.sort(key=lambda x: (-x["streak"], x["id"]))
        return items[:limit]

    async def broadcast_leaderboard(self):
        payload = json.dumps({
            "type": "leaderboard_update",
            "leaderboard": self.top_leaderboard(),
        })
        targets = [ws for ws in list(self.clients.keys()) if ws.open]
        if targets:
            await asyncio.gather(*(ws.send(payload) for ws in targets), return_exceptions=True)

    async def send(self, ws, data):
        if ws.open:
            await ws.send(json.dumps(data))

    def remove_from_queues(self, ws):
        for q in self.queues.values():
            if ws in q:
                q.remove(ws)

    async def cleanup_room(self, ws):
        state = self.clients.get(ws)
        if not state:
            return
        room_id = state.get("room_id")
        if not room_id or room_id not in self.rooms:
            return
        room = self.rooms.pop(room_id)
        for peer_ws in (room["X"], room["O"]):
            if peer_ws in self.clients:
                self.clients[peer_ws]["room_id"] = None
                self.clients[peer_ws]["symbol"] = None
            if peer_ws is not ws:
                await self.send(peer_ws, {"type": "opponent_left"})

    async def handle_find_match(self, ws, msg):
        state = self.clients[ws]
        self.remove_from_queues(ws)
        await self.cleanup_room(ws)

        queue_mode = msg.get("queue_mode") if msg.get("queue_mode") in ("online", "ranked") else "online"
        raw_id = str(msg.get("unique_id") or "").strip().upper()
        user_id = raw_id if ID_RE.match(raw_id) else f"USR-{uuid.uuid4().hex[:8].upper()}"

        streak = max(0, min(10, int(msg.get("streak") or 0))) if queue_mode == "ranked" else 0
        state.update({
            "user_id": user_id,
            "queue_mode": queue_mode,
            "streak": streak,
            "room_id": None,
            "symbol": None,
        })

        if queue_mode == "ranked":
            self.leaderboard[user_id] = {
                "id": user_id,
                "streak": streak,
                "rank": rank_for_streak(streak),
            }
            await self.broadcast_leaderboard()

        await self.send(ws, {"type": "welcome", "player_id": user_id})

        queue = self.queues[queue_mode]
        # Cerca un avversario reale già in coda
        opponent_ws = None
        while queue:
            candidate = queue.pop(0)
            if candidate is not ws and candidate in self.clients and candidate.open:
                opponent_ws = candidate
                break

        if opponent_ws is None:
            queue.append(ws)
            await self.send(ws, {"type": "queued"})
            return

        room_id = f"room-{uuid.uuid4().hex[:8]}"
        p1_sym, p2_sym = ("X", "O") if uuid.uuid4().int % 2 == 0 else ("O", "X")
        self.rooms[room_id] = {
            "id": room_id,
            "mode": queue_mode,
            "X": ws if p1_sym == "X" else opponent_ws,
            "O": opponent_ws if p1_sym == "X" else ws,
            "board": [" "] * 9,
            "turn": "X",
            "rematch_votes": set(),
            "scored": False,
        }
        self.clients[ws]["room_id"] = room_id
        self.clients[ws]["symbol"] = p1_sym
        self.clients[opponent_ws]["room_id"] = room_id
        self.clients[opponent_ws]["symbol"] = p2_sym

        opp_state = self.clients[opponent_ws]
        await self.send(ws, {
            "type": "match_found",
            "room_id": room_id,
            "symbol": p1_sym,
            "opponent_id": opp_state["user_id"],
        })
        await self.send(opponent_ws, {
            "type": "match_found",
            "room_id": room_id,
            "symbol": p2_sym,
            "opponent_id": user_id,
        })

    async def handle_move(self, ws, msg):
        state = self.clients[ws]
        room_id = state.get("room_id")
        symbol = state.get("symbol")
        if not room_id or room_id not in self.rooms:
            return
        room = self.rooms[room_id]
        if room["turn"] != symbol:
            return

        idx = msg.get("index")
        if not isinstance(idx, int) or not (0 <= idx <= 8) or room["board"][idx] != " ":
            return

        room["board"][idx] = symbol
        opp_sym = "O" if symbol == "X" else "X"
        opp_ws = room[opp_sym]
        await self.send(opp_ws, {"type": "opponent_move", "index": idx})

        win_line = check_winner(room["board"], symbol)
        is_draw = " " not in room["board"]

        if (win_line or is_draw) and room["mode"] == "ranked" and not room["scored"]:
            room["scored"] = True
            winner_id = state["user_id"] if win_line else None
            loser_id = self.clients[opp_ws]["user_id"] if win_line else None

            if winner_id:
                w_streak = min(10, self.leaderboard.get(winner_id, {}).get("streak", 0) + 1)
                self.leaderboard[winner_id] = {
                    "id": winner_id,
                    "streak": w_streak,
                    "rank": rank_for_streak(w_streak),
                }
                self.leaderboard[loser_id] = {
                    "id": loser_id,
                    "streak": 0,
                    "rank": rank_for_streak(0),
                }
                await self.broadcast_leaderboard()
        else:
            room["turn"] = opp_sym

    async def handle_rematch(self, ws):
        state = self.clients[ws]
        room_id = state.get("room_id")
        if not room_id or room_id not in self.rooms:
            return
        room = self.rooms[room_id]
        room["rematch_votes"].add(ws)
        if len(room["rematch_votes"]) >= 2:
            room["board"] = [" "] * 9
            room["turn"] = "X"
            room["rematch_votes"].clear()
            room["scored"] = False
            for peer_ws in (room["X"], room["O"]):
                await self.send(peer_ws, {"type": "rematch_start"})

    async def handler(self, ws):
        self.clients[ws] = {"user_id": None, "queue_mode": None, "streak": 0, "room_id": None, "symbol": None}
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                msg_type = msg.get("type")
                if msg_type == "find_match":
                    await self.handle_find_match(ws, msg)
                elif msg_type == "move":
                    await self.handle_move(ws, msg)
                elif msg_type == "rematch":
                    await self.handle_rematch(ws)
        finally:
            self.remove_from_queues(ws)
            await self.cleanup_room(ws)
            self.clients.pop(ws, None)


async def main():
    port = int(os.environ.get("PORT", "8765"))
    server = TrisServer()
    async with websockets.serve(server.handler, "0.0.0.0", port, ping_interval=20, ping_timeout=20):
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
