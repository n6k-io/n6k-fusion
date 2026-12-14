from starlette.websockets import WebSocket, WebSocketDisconnect

from n6k_fusion._core import Core


class Server:
    async def serve(self, websocket: WebSocket) -> None:
        await websocket.accept()
        core = Core()
        try:
            while True:
                frame = await websocket.receive_bytes()
                for out in core.receive(frame):
                    await websocket.send_bytes(out)
        except WebSocketDisconnect:
            pass
