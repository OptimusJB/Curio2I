import asyncio

import websockets
from websockets.asyncio.server import serve
import json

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

        # type handler contient toutes les fonctions à appeler selon le type de requête
        # note : toutes les fonctions doivent avoir en paramètre uniquement self et websocket
        self.type_handler = {"try_connexion":self.try_connexion}

    async def try_connexion(self, websocket):
        pass

    async def handler(self, websocket:websockets.ServerConnection):
        # fonction appelée à chaque connexion

        # si une connexion est déjà active, on l'arrête
        if (self.connexion_active is not None):
            print(f"Tentative de connexion par {websocket.remote_address} alors que quelqu'un est déjà connecté")
            await websocket.send("&ALREADY_CONNECTED&")
            await websocket.close()
            return

        print(f"Nouvelle connexion par {websocket.remote_address}")
        self.connexion_active = websocket

        async for message in websocket:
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
                self.type_handler[requete["type"]](websocket)

            else:
                # bytes reçus
                pass
            await websocket.send(message)

        self.connexion_active = None
        print("Connexion fermée")

    async def main(self):
        server = await serve(self.handler, "localhost", 25565, ping_interval=5, ping_timeout=20, write_limit=(LIMITE_BASSE, LIMITE_HAUTE), max_queue=PAQUETS_ENTRANT_EN_ATTENTE_MAX, max_size=TAILLE_PAQUET)
        print("serveur démarré")
        await server.serve_forever()

    def start(self):
        asyncio.run(self.main())


if __name__ == '__main__':
    WebSocketPeer().start()
