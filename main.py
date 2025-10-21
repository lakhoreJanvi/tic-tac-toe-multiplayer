import json
import uuid
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import HTMLResponse
from typing import Dict, List, Optional
from dataclasses import dataclass, field
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Table, MetaData
from sqlalchemy.sql import func
from sqlalchemy.orm import sessionmaker
import datetime
import os

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./tictactoe.db")

engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False} if "sqlite" in DATABASE_URL else {})
metadata = MetaData()
SessionLocal = sessionmaker(bind=engine)

games_table = Table(
    "games", metadata,
    Column("id", String, primary_key=True),
    Column("player_x", String),
    Column("player_o", String),
    Column("moves", String),
    Column("winner", String),
    Column("created_at", DateTime, default=func.now())
)

leaderboard_table = Table(
    "leaderboard", metadata,
    Column("player", String, primary_key=True),
    Column("wins", Integer, default=0),
    Column("losses", Integer, default=0),
    Column("draws", Integer, default=0),
    Column("time_spent", Integer, default=0), 
)

metadata.create_all(engine)

app = FastAPI(title="TicTacToe - Server Authoritative")

@dataclass
class PlayerConn:
    ws: WebSocket
    player_id: str
    name: str
    token: str

@dataclass
class GameRoom:
    id: str
    player_x: PlayerConn
    player_o: PlayerConn
    board: List[Optional[str]] = field(default_factory=lambda: [None]*9)
    turn: str = "X"
    moves: List[dict] = field(default_factory=list)
    finished: bool = False
    winner: Optional[str] = None
    created_at: datetime.datetime = field(default_factory=datetime.datetime.utcnow)

matchmaking_queue: List[PlayerConn] = []
rooms: Dict[str, GameRoom] = {}
ws_to_player: Dict[str, PlayerConn] = {}

def create_token() -> str:
    return str(uuid.uuid4())

def check_winner(board: List[Optional[str]]) -> Optional[str]:
    wins = [
        (0,1,2), (3,4,5), (6,7,8),
        (0,3,6), (1,4,7), (2,5,8),
        (0,4,8), (2,4,6)
    ]
    for a,b,c in wins:
        if board[a] and board[a] == board[b] == board[c]:
            return board[a]
    if all(cell is not None for cell in board):
        return "DRAW"
    return None

def persist_game(room: GameRoom):
    sess = SessionLocal()
    try:
        end_time = datetime.datetime.utcnow()
        game_duration = int((end_time - room.created_at).total_seconds())

        sess.execute(games_table.insert().values(
            id=room.id,
            player_x=room.player_x.name,
            player_o=room.player_o.name,
            moves=json.dumps(room.moves),
            winner=room.winner,
            created_at=room.created_at
        ))
        if room.winner == "X":
            update_leaderboard(sess, room.player_x.name, win=1, time_spent=game_duration)
            update_leaderboard(sess, room.player_o.name, loss=1, time_spent=game_duration)
        elif room.winner == "O":
            update_leaderboard(sess, room.player_o.name, win=1, time_spent=game_duration)
            update_leaderboard(sess, room.player_x.name, loss=1, time_spent=game_duration)
        elif room.winner == "DRAW":
            update_leaderboard(sess, room.player_x.name, draw=1, time_spent=game_duration)
            update_leaderboard(sess, room.player_o.name, draw=1, time_spent=game_duration)
        sess.commit()
    except Exception as e:
        sess.rollback()
        print("Persist error:", e)
    finally:
        sess.close()

def update_leaderboard(sess, player: str, win=0, loss=0, draw=0, time_spent=0):
    existing = sess.execute(leaderboard_table.select().where(leaderboard_table.c.player==player)).fetchone()
    if existing:
        sess.execute(leaderboard_table.update().where(leaderboard_table.c.player==player).values(
            wins=existing.wins + win,
            losses=existing.losses + loss,
            draws=existing.draws + draw,
            time_spent=(existing.time_spent or 0) + time_spent
        ))
    else:
        sess.execute(leaderboard_table.insert().values(
            player=player, wins=win, losses=loss, draws=draw, time_spent=time_spent
        ))

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    token = None
    player_conn: Optional[PlayerConn] = None
    try:
        while True:
            data_text = await ws.receive_text()
            data = json.loads(data_text)
            typ = data.get("type")
            if typ == "join":
                name = data.get("name") or f"player_{str(uuid.uuid4())[:6]}"
                token = create_token()
                player_conn = PlayerConn(ws=ws, player_id=token, name=name, token=token)
                ws_to_player[token] = player_conn
                await ws.send_text(json.dumps({"type":"joined","token":token,"name":name}))
                await enqueue_player(player_conn)
            elif typ == "move":
                room_id = data.get("room_id")
                cell = int(data.get("cell"))
                token = data.get("token")
                await handle_move(room_id, token, cell)
            elif typ == "list_leaderboard":
                await send_leaderboard(ws)
            else:
                await ws.send_text(json.dumps({"type":"error","message":"unknown message type"}))
    except WebSocketDisconnect:
        if player_conn:
            if player_conn in matchmaking_queue:
                matchmaking_queue.remove(player_conn)
        return

async def enqueue_player(player: PlayerConn):
    if player in matchmaking_queue:
        return
    matchmaking_queue.append(player)
    if len(matchmaking_queue) >= 2:
        p1 = matchmaking_queue.pop(0)
        p2 = matchmaking_queue.pop(0)
        room_id = str(uuid.uuid4())
        room = GameRoom(id=room_id, player_x=p1, player_o=p2)
        rooms[room_id] = room
        await send_to_player(p1.ws, {"type":"start_game","room_id":room_id,"mark":"X","opponent":p2.name,"board":room.board,"turn":room.turn})
        await send_to_player(p2.ws, {"type":"start_game","room_id":room_id,"mark":"O","opponent":p1.name,"board":room.board,"turn":room.turn})
        print(f"Room {room_id} created: {p1.name} vs {p2.name}")

async def send_to_player(ws: WebSocket, msg: dict):
    try:
        await ws.send_text(json.dumps(msg))
    except Exception as e:
        print("send error:", e)

async def handle_move(room_id: str, token: str, cell: int):
    room = rooms.get(room_id)
    if not room:
        return
    player_side = None
    if room.player_x.token == token:
        player_side = "X"
    elif room.player_o.token == token:
        player_side = "O"
    else:
        return
    if room.finished:
        await send_to_player(ws=room.player_x.ws, msg={"type":"error","message":"game already finished"})
        return
    if player_side != room.turn:
        await send_to_player(room.player_x.ws, {"type":"error","message":"not your turn"})
        await send_to_player(room.player_o.ws, {"type":"error","message":"not your turn"})
        return
    if cell < 0 or cell > 8 or room.board[cell] is not None:
        await send_to_player(room.player_x.ws, {"type":"error","message":"invalid move"})
        await send_to_player(room.player_o.ws, {"type":"error","message":"invalid move"})
        return
    room.board[cell] = player_side
    room.moves.append({"by":player_side,"cell":cell,"at":datetime.datetime.utcnow().isoformat()})
    res = check_winner(room.board)
    if res:
        room.finished = True
        room.winner = res
        persist_game(room)
        await send_to_player(room.player_x.ws, {"type":"game_update","board":room.board,"turn":room.turn,"finished":room.finished,"winner":room.winner})
        await send_to_player(room.player_o.ws, {"type":"game_update","board":room.board,"turn":room.turn,"finished":room.finished,"winner":room.winner})
        rooms.pop(room_id, None)
        return
    room.turn = "O" if room.turn == "X" else "X"
    await send_to_player(room.player_x.ws, {"type":"game_update","board":room.board,"turn":room.turn,"finished":room.finished})
    await send_to_player(room.player_o.ws, {"type":"game_update","board":room.board,"turn":room.turn,"finished":room.finished})

@app.get("/leaderboard")
def get_leaderboard():
    sess = SessionLocal()
    try:
        rows = sess.execute(leaderboard_table.select().order_by(leaderboard_table.c.wins.desc())).fetchall()
        data = [{"player":r.player,"wins":r.wins,"losses":r.losses,"draws":r.draws, "time_spent": r.time_spent or 0} for r in rows]
        return {"leaderboard":data}
    finally:
        sess.close()

async def send_leaderboard(ws: WebSocket):
    sess = SessionLocal()
    try:
        rows = sess.execute(leaderboard_table.select().order_by(leaderboard_table.c.wins.desc())).fetchall()
        data = [{"player":r.player,"wins":r.wins,"losses":r.losses,"draws":r.draws, "time_spent": r.time_spent or 0} for r in rows]
        await ws.send_text(json.dumps({"type":"leaderboard","data":data}))
    finally:
        sess.close()

@app.get("/")
def index():
    with open("client.html","r") as f:
        return HTMLResponse(f.read())
