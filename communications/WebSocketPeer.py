import asyncio

import websockets
from websockets.asyncio.server import serve
import json
import time

# zone macros
PING_TIME = 5   # temps entre les ping
TIMEOUT_TIME = 20   # temps limite où la connexion est fermée si aucun pong n'est reçu

LIMITE_HAUTE = 256 * 1024 # activation backpressure
LIMITE_BASSE = 64 * 1024 # désactivation backpressure

TAILLE_PAQUET = 64 * 1024  # 65536 octets (64ko), ATTENTION à bien vérifier que le client possède la même taille de paquet
PAQUETS_ENTRANT_EN_ATTENTE_MAX = 100    # backpressure si atteint

class WebSocketPeer:
    # TODO faire une fonction d'envoi qui vérifie la taille avant envoi
    def __init__(self):
        self.connexion_active = None    # une seule connexion autorisée
        self.last_ping = 0

        # type handler contient toutes les fonctions à appeler selon le type de requête
        # note : toutes les fonctions doivent avoir en paramètre uniquement self, websocket et data
        self.type_handler = {"ping":self.ping}

    async def ping(self, websocket, data):
        print("Ping reçu")
        pass

    async def handler(self, websocket:websockets.ServerConnection):
        # fonction appelée à chaque connexion

        # si une connexion est déjà active, on l'arrête
        if (self.connexion_active is not None):
            print(f"Tentative de connexion par {websocket.remote_address} alors que quelqu'un est déjà connecté")
            await websocket.send(json.dumps({"type":"already connected"}))
            await websocket.close()
            return

        print(f"Nouvelle connexion par {websocket.remote_address}")
        self.connexion_active = websocket

        # on reset le temps
        self.last_ping = time.time()

        try:
            async for message in websocket:
                # on reset le temps
                self.last_ping = time.time()

                if isinstance(message, str):
                    # message texte reçu
                    # normalement c'est du json de la forme {"type", ...}
                    try:
                        requete = json.loads(message)
                    except json.JSONDecodeError:
                        print(f"Erreur lors de la transformation en json, le message était : {message}")
                        break   # on coupe la connexion

                    # on fait quelques vérifications de conformité de la requête
                    if "type" not in requete.keys():
                        print(f"La requête ne contient pas la clé 'type', le message était {message}")
                        break

                    if requete["type"] not in self.type_handler.keys():
                        print(f"Le type de la requête n'existe pas, le message était {message}")
                        break

                    # on appelle la bonne fonction en fonction du type de la requête
                    await self.type_handler[requete["type"]](websocket, message)

                else:
                    # bytes reçus
                    pass
        finally:
            self.connexion_active = None
            print("Connexion fermée")

    async def timeout_check(self):
        while True:
            if self.connexion_active is not None:
                # on check le temps depuis le dernier ping
                if time.time() - self.last_ping > TIMEOUT_TIME:
                    print("Timeout déclenché")
                    await self.connexion_active.close()
                    continue

                # on envoie un ping
                try:
                    # on met un try au cas où la connexion a été fermée entre temps
                    await self.connexion_active.send(json.dumps({"type":"ping"}))
                except websockets.ConnectionClosed:
                    pass


            await asyncio.sleep(PING_TIME)

    async def main(self):
        # création du serveur avec les différents paramètres
        server = await serve(self.handler, "localhost", 25565, ping_interval=None, ping_timeout=None, write_limit=(LIMITE_HAUTE, LIMITE_BASSE), max_queue=PAQUETS_ENTRANT_EN_ATTENTE_MAX, max_size=TAILLE_PAQUET)

        # lancement de la boucle de ping
        timeout = asyncio.create_task(self.timeout_check())
        print("serveur démarré")
        await server.serve_forever()

    def start(self):
        asyncio.run(self.main())


if __name__ == '__main__':
    WebSocketPeer().start()
