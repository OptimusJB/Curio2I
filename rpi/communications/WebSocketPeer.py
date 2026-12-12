# Note : les modules doivent vérifier pin_bon (seulement pour ceux qui ne passent pas par les receive_queue) et vérifier qu'une connexion est active avant d'envoyer
# Il faut aussi bien vérifier que le websocket du début est bien celui de fin (sinon cela veut dire que le client a changé)

import asyncio

import websockets
from websockets.asyncio.server import serve
import json
import time
from save.Save import save

# zone macros
PING_TIME = 5   # temps entre les ping
TIMEOUT_TIME = 20   # temps limite où la connexion est fermée si aucun pong n'est reçu

LIMITE_HAUTE = 256 * 1024 # activation backpressure
LIMITE_BASSE = 64 * 1024 # désactivation backpressure

TAILLE_PAQUET = 64 * 1024  # 65536 octets (64ko)

TAILLE_MAX_PAQUET_ENTRANT = TAILLE_PAQUET * 2
PAQUETS_ENTRANT_EN_ATTENTE_MAX = 100    # backpressure si atteint

COOLDOWN_PIN = 5    # temps entre les essais pour entrer le pin, en sec

class WebSocketPeer:
    # TODO faire une fonction d'envoi qui vérifie la taille avant envoi
    def __init__(self):
        self.connexion_active = None    # une seule connexion autorisée
        self.pin_bon = False
        self.pin_cooldown = time.monotonic() - COOLDOWN_PIN
        self.last_ping = 0

        # type handler contient toutes les fonctions à appeler selon le type de requête
        # note : toutes les fonctions doivent avoir en paramètre uniquement self et requête (de la forme {"commande":{"type"}, "data"}
        self.type_handler = {"ping":self.ping, "try_pin":self.try_pin, "changer_pin":self.changer_pin}
        self.type_without_pin = ["ping", "try_pin"]

        self._send_queue = {}    # contient des Queue : chaque module a sa liste identifiée par sa clé (voir Camera.py pour exemple)
        self._receive_queue = {} # contient des Queue : chaque module a sa liste identifiée par sa clé

        self.data = bytearray() # séquence de bytes mutable

        self.input_queue, self.output_queue = None, None

    async def ping(self, requete):
        print("Ping reçu")
        pass

    async def try_pin(self, requete):
        try:
            # on check d'abord le cooldown
            if time.monotonic() - self.pin_cooldown < COOLDOWN_PIN:
                self.output_queue.put_nowait(self.create_commande({"rep":"cooldown", "type": "try_pin"}, bytearray()))
                await self.connexion_active.close(4002, "cooldown")
                return

            pin = str(requete["commande"]["pin"])
            if pin == str(save.get_save("pin")):
                # l'utilisateur peut se connecter
                self.pin_bon = True
                self.output_queue.put_nowait(self.create_commande({"rep":"good", "type": "try_pin"}, bytearray()))
            else:
                self.output_queue.put_nowait(self.create_commande({"rep":"bad", "type": "try_pin"}, bytearray()))
                self.pin_cooldown = time.monotonic()
                await self.connexion_active.close(4003, "bad")
        except Exception as e:
            print(f"try_pin error : {e}")
            self.output_queue.put_nowait(self.create_commande({"rep":"bad", "type": "try_pin"}, bytearray()))
            await self.connexion_active.close(4002, "bad")

    async def changer_pin(self, requete):
        try:
            if save.set_save("pin", str(requete["commande"]["pin"])):
                self.output_queue.put_nowait(self.create_commande({"rep":"good", "type": "changer_pin"}, bytearray()))
            else:
                self.output_queue.put_nowait(self.create_commande({"rep": "bad", "type": "changer_pin"}, bytearray()))
        except Exception as e:
            print(f"changer_pin error : {e}")
            self.output_queue.put_nowait(self.create_commande({"rep":"bad", "type": "changer_pin"}, bytearray()))

    def est_utilisateur_connecte(self, websocket) -> bool:
        return self.connexion_active is not None and self.pin_bon and self.connexion_active == websocket

    def get_utilisateur_actuel(self):
        return self.connexion_active

    def add_io_queues(self, nom_module:str):
        # fonction qui permet à un module d'écouter et envoyer des commandes sur le réseau

        # on vérifie d'abord si le nom de module existe déjà
        if nom_module in self._send_queue.keys() or nom_module in self._receive_queue.keys():
            raise ValueError(f"le nom de module '{nom_module}' est déjà pris")

        # maxsize à 0 pour que put soit toujours instantané (utilise sinon io_queues_full_clear pourrait être appelée entre le "is self.connexion_active" et le "queue.put" d'un module)
        self._send_queue[nom_module] = asyncio.Queue(maxsize=0)
        self._receive_queue[nom_module] = asyncio.Queue(maxsize=0)

        return self._receive_queue[nom_module], self._send_queue[nom_module]

    def __get_input_queue(self, nom_module:str):
        # fonction qui permet de récupérer la Queue contenant les données venant du serveur
        # retourne None si le nom du module n'existe pas
        if nom_module not in self._receive_queue.keys():
            return None
        return self._receive_queue[nom_module]

    def __get_output_queue(self, nom_module:str):
        # fonction qui permet de récupérer la Queue contenant les données à envoyer sur le réseau
        # retourne None si le nom du module n'existe pas
        if nom_module not in self._send_queue.keys():
            return None
        return self._send_queue[nom_module]

    def io_queues_full_clear(self):
        # fonction qui vide les queues
        for queue in self._send_queue.values():
            while not queue.empty():
                queue.get_nowait()
        for queue in self._receive_queue.values():
            while not queue.empty():
                queue.get_nowait()

    def io_queues_full_replace(self):
        # fonction remplace les queues
        for nom_module in self._send_queue.keys():
            self._send_queue[nom_module] = asyncio.Queue(maxsize=0)
        for nom_module in self._receive_queue.keys():
            old_input = self._receive_queue[nom_module]
            self._receive_queue[nom_module] = asyncio.Queue(maxsize=0)
            old_input.put_nowait(self.create_commande({"type":"new_queues", "output":self._send_queue[nom_module], "input":self._receive_queue[nom_module]}, bytearray()))

    def io_queues_send_reset(self):
        # fonction envoie à tous les modules une commande de reset
        for queue in self._receive_queue.values():
            queue.put_nowait(self.create_commande({"type":"reset"}, bytearray()))  # normalement ne crash pas car on l'appelle juste après io_queues_full_clear

    def create_commande(self, commande:dict, data):
        # fonction qui crée un dictionnaire pouvant être envoyé vers le client où vers les modules
        # data peut être égal à un memoryview, bytearray ou bytes
        # ATTENTION l'élément data n'est pas copié (memoryview et bytearray)
        if not (isinstance(commande, dict) and isinstance(data, (bytearray, bytes, memoryview))):
            raise ValueError(f"commande ou data invalide, commande={commande}, data={data}")

        # fonction qui renvoie une commande valide à envoyer aux modules
        if not "type" in commande.keys():
            raise ValueError(f"la clé 'type' n'est pas dans la commande : {commande}")
        return {"commande":commande, "data":data}

    async def timeout_pin(self, websocket):
        try:
            await asyncio.sleep(10)

            if websocket == self.connexion_active and not self.pin_bon:
                await websocket.close()
        except asyncio.CancelledError:  # Cancelled
            return

    async def handler(self, websocket:websockets.ServerConnection):
        # fonction appelée à chaque connexion

        # si une connexion est déjà active, on l'arrête
        if (self.connexion_active is not None):
            print(f"Tentative de connexion par {websocket.remote_address} alors que quelqu'un est déjà connecté")
            #await self.envoyer(websocket, self.create_commande({"type":"already connected"}, bytearray()))
            await websocket.close(4001, "already connected")
            return

        print(f"Nouvelle connexion par {websocket.remote_address}")
        self.io_queues_full_replace()  # on jette tout ce qui a été déposé hors connexion
        self.input_queue = self.__get_input_queue("serveur")
        self.output_queue = self.__get_output_queue("serveur")
        self.connexion_active = websocket

        # on reset le temps
        self.last_ping = time.monotonic()

        # on lance une tâche qui va déconnecter le client si celui-ci n'entre pas le bon pin dans les 10 sec
        timeout_pin = asyncio.create_task(self.timeout_pin(websocket))
        try:
            async for message in websocket: # boucle infinie
                # on reset le temps
                self.last_ping = time.monotonic()

                if isinstance(message, str):
                    # message texte reçu
                    # normalement c'est du json de la forme {"type", ...}
                    try:
                        requete = json.loads(message)
                    except json.JSONDecodeError:
                        print(f"Erreur lors de la transformation en json, le message était : {message}")
                        await websocket.close(1008, "Parsing JSON échoué")
                        break   # on coupe la connexion

                    # on fait quelques vérifications de conformité de la requête
                    if not isinstance(requete, dict):
                        print(f"La requête n'est pas un dict, le message était {message}")
                        await websocket.close(1008, "La requête n'est pas un dict")
                        break

                    if "type" not in requete.keys():
                        print(f"La requête ne contient pas la clé 'type', le message était {message}")
                        await websocket.close(1008, "La requête ne contient pas la clé 'type'")
                        break

                    # on vérifie que le client a mis le bon pin
                    if not self.pin_bon and (not requete["type"] in self.type_without_pin or "for" in requete.keys()):
                        print(f"La requête ne peut pas être exécutée sans avoir envoyé le pin, le message était {message}")
                        await websocket.close(1008, "pin requis")
                        break

                    if requete["type"] in ("new_queues", "reset"):
                        print(f"La requête contient un type réservé, le message était {message}")
                        await websocket.close(1008, "type réservé")
                        break

                    # si la requête contient un for, c'est pour un module, sinon c'est pour websocketpeer
                    if "for" in requete.keys():
                        if requete["for"] not in self._receive_queue.keys():
                            print(f"Le destinataire du for n'existe pas, le message était {message}")
                            await websocket.close(1008, "Le destinataire du for n'existe pas")
                            break

                        # on met la requête dans la queue correspondante
                        self._receive_queue[requete["for"]].put_nowait(self.create_commande(requete, self.data.copy()))
                        self.data.clear()

                    elif requete["type"] not in self.type_handler.keys():   # on le teste après for, car le type n'est pas forcément dans type_handler
                        print(f"Le type de la requête n'existe pas, le message était {message}")
                        await websocket.close(1008, "type invalide")
                        break

                    else:
                        # on appelle la bonne fonction en fonction du type de la requête
                        # penser à mettre un try pour éviter le crash
                        await self.type_handler[requete["type"]](self.create_commande(requete, self.data.copy()))
                        self.data.clear()

                else:
                    # bytes reçus, on l'ajoute au data
                    if not self.pin_bon:
                        await websocket.close(1008, "pin requis")
                        break
                    self.data.extend(message)


        except websockets.ConnectionClosed:
            pass

        finally:
            self.connexion_active = None
            self.pin_bon = False
            self.data.clear()

            # on clear les queues
            # note : les queues sont toujours là, elles sont juste vidées
            self.io_queues_full_clear()
            # on envoie aussi un reset aux modules
            self.io_queues_send_reset()

            # on arrête le timeout
            if not timeout_pin.done():
                timeout_pin.cancel()
                await timeout_pin
            print("Connexion fermée")


    async def timeout_check(self):
        while True:
            await asyncio.sleep(PING_TIME)

            if self.connexion_active is not None:
                # on check le temps depuis le dernier ping
                if time.monotonic() - self.last_ping > TIMEOUT_TIME:
                    print("Timeout déclenché")
                    await self.connexion_active.close()
                    continue

                # on envoie un ping
                """
                try:
                    await self.envoyer({"type":"ping"})
                except websockets.ConnectionClosed:
                    pass
                """
                self.output_queue.put_nowait(self.create_commande({"type":"ping"}, bytearray()))

    async def envoyer(self, websocket, element_envoi:dict) -> int:
        # fonction qui vérifie la conformité de l'élément à envoyer, puis l'envoi sur le réseau
        # renvoie 1 si le message a été envoyé (connexion active), 0 si paquet invalide, -1 si réseau perdu entre temps
        # element_envoi doit être soit un dictionnaire de requête (généré avec self.create_commande)
        if websocket is None:
            print("envoyer : websocket invalide")
            return -1

        # on vérifie que c'est un dict
        if not isinstance(element_envoi, dict):
            print(f"envoyer : element_envoi n'est pas un dict et est donc ignoré : {element_envoi}")
            return 0

        # on vérifie que type est présent
        if "commande" not in element_envoi or "data" not in element_envoi.keys():
            print(f"envoyer : element_envoi invalide (clé commande ou data absente) et donc ignoré : {element_envoi}")
            return 0

        commande = element_envoi["commande"]
        data = element_envoi["data"]

        # on vérifie que commande est un dict
        if not isinstance(commande, dict):
            print(f"envoyer : la commande n'est pas un dict et est donc ignorée : {commande}")
            return 0

        # on vérifie que data est une séquence de bytes
        if not isinstance(data, (bytes, bytearray, memoryview)):
            print(f"envoyer : data n'est pas une séquence de bytes et est donc ignorée : {data}")
            return 0

        # on vérifie la conformité de la commande
        if "type" not in commande.keys():
            print(f"envoyer : la clé 'type' n'est pas dans la commande et est donc ignoré : {commande}")
            return 0

        commande_str = json.dumps(commande)

        # on vérifie la taille
        taille = len(bytes(commande_str, "utf-8"))
        if taille > TAILLE_PAQUET:
            print(f"Attention : le json à envoyer dépasse la taille maximale d'un paquet {taille} > {TAILLE_PAQUET} et est donc ignoré. Envisagez d'envoyer les données sous forme de bytes")
            return 0

        liste_paquets = []

        # on découpe les bytes pour faire des morceaux de TAILLE_PAQUET bytes
        mv = memoryview(data)  # on utilise memoryview car cela permet de ne pas tout recopier dans un tableau --> rapide
        for i in range(0, len(mv), TAILLE_PAQUET):
            liste_paquets.append(mv[i:i+TAILLE_PAQUET])

        liste_paquets.append(commande_str)

        for paquet in liste_paquets:
            try:
                await websocket.send(paquet)
            except websockets.ConnectionClosed:
                print("échec de l'envoi du message : connexion fermée entre temps")
                return -1

        return 1

    async def boucle_envoi(self):
        # ATTENTION à appeler à la fin de l'initialisation de tous les modules
        # car les Queue concernées ne changent pas lors du await
        # fonction qui récupère un élément parmi les queues disponibles et qui l'envoie
        queues_tasks = []
        try:
            while True:
                # si le serveur n'est pas connecté, on attend et on recommence
                if self.connexion_active is None:
                    await asyncio.sleep(1)
                    continue

                queues_tasks.clear()
                queue = dict(self._send_queue)  # on fait une copie (important pour la vérification que les queues sont toujours valides plus tard)

                # on redécouvre les queues (c'est uniquement à ce moment que les nouvelles arrivent
                for nom, element in queue.items():
                    queues_tasks.append(asyncio.create_task(element.get(), name=nom))

                # si la liste des queues est vide, on attend et on recommence
                if len(queues_tasks) == 0:
                    await asyncio.sleep(1)
                    continue

                # on attend qu'une queue ne soit pas vide
                done, pending = await asyncio.wait(queues_tasks, timeout=1, return_when=asyncio.FIRST_COMPLETED)    # timeout à 1 pour éviter de bloquer quand on change les queues

                for task in pending:
                    task.cancel()   # on annule les get non terminées
                if pending:
                    # on attend que les get se terminent
                    # note : comme gather prend une tâche par paramètre et non une liste, on utilise *
                    websocket_actuel = self.connexion_active
                    await asyncio.gather(*pending, return_exceptions=True)

                    if websocket_actuel != self.connexion_active:
                        # un autre s'est connecté depuis, on jette
                        continue

                for task in done:
                    # si le pin n'a pas été validé, on ne traite que les envois du serveur et on jette le reste
                    if not self.pin_bon and task.get_name() != "serveur":
                        #print(f"Le module '{task.get_name()}' a envoyé avant la validation du pin : jeté")
                        continue

                    # on vérifie que la queue est toujours à jour (possible que non à cause du wait(queue_tasks)
                    if queue[task.get_name()] != self._send_queue[task.get_name()]:
                        print(f"Tentative d'envoi sur queue datée, on ignore")
                        continue

                    element_envoi = task.result()
                    if await self.envoyer(self.connexion_active, element_envoi) == -1:
                        # erreur réseau, on stoppe tout
                        break

        finally:
            # on arrête les potentielles tâches encore en cours
            for task in queues_tasks:
                task.cancel()
            if queues_tasks:
                await asyncio.gather(*queues_tasks, return_exceptions=True)


    async def main(self):
        # création du serveur avec les différents paramètres
        server = await serve(self.handler, "0.0.0.0", 25565, ping_interval=None, ping_timeout=None, write_limit=(LIMITE_HAUTE, LIMITE_BASSE), max_queue=PAQUETS_ENTRANT_EN_ATTENTE_MAX, max_size=TAILLE_MAX_PAQUET_ENTRANT)

        # lancement de la boucle de ping
        self.timeout = asyncio.create_task(self.timeout_check())
        print("serveur démarré")
        await server.serve_forever()

    def start(self):
        self.input_queue, self.output_queue = self.add_io_queues("serveur")
        return asyncio.create_task(self.main())

    def start_envoi(self):
        # à appeler à la toute fin de main
        self.envoi = asyncio.create_task(self.boucle_envoi())   # on le met dans un attribut pour garder une référence et éviter le garbage collector


websocketpeer = WebSocketPeer()
