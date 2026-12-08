import asyncio
from communications.WebSocketPeer import websocketpeer
from camera.Camera import camera

async def main():
    task = websocketpeer.start()
    camera.start()
    websocketpeer.start_envoi() # doit être à la fin de main

    await task  # le programme s'arrête quand le serveur websocket s'arrête

if __name__ == '__main__':
    asyncio.run(main())