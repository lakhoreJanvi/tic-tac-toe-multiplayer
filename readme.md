# TicTacToe - Server Authoritative Multiplayer

## Summary
This project implements a server-authoritative multiplayer Tic-Tac-Toe using FastAPI (Python) and WebSockets. It includes:
- Server-managed game state and validation
- Matchmaking queue (pairs players into rooms)
- Persistent game records and a simple leaderboard (SQLite)
- Mobile-friendly web client (client.html)
- Dockerfile for deployment

## Tech stack
- FastAPI + WebSockets
- SQLite + SQLAlchemy
- HTML / JS frontend (mobile friendly)
- Docker for deployment

## How to run locally (Mac)
1. Clone repo
2. `cd tictactoe-server`
3. Create virtual env:
4. Start server:
`uvicorn main:app --reload --host 0.0.0.0 --port 8000`
5. Open `http://localhost:8000` in two browser windows or two devices and press "Join Matchmaking".

## Deployment
- Docker included: `docker build -t tictactoe-server .`
- Deploy Docker image to Render/Heroku/AWS ECS.

## Files
- `main.py` — FastAPI server & WebSocket handlers
- `client.html` — web client (served from `/`)
- `requirements.txt`, `Dockerfile`

## Design choices & notes
- Server-authoritative: All moves are validated server-side to prevent cheating.
- Matchmaking: FIFO queue; scales by creating independent room objects (in-memory).
- Persistence: SQLite for simplicity. For production, switch to Postgres.
- Leaderboard records are updated at game end.
- Simple reconnect handling can be added: map token -> room & rebind websocket on reconnect.
