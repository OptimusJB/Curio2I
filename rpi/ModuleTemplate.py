from communications.WebSocketPeer import websocketpeer
import asyncio

NOM_MODULE = "ModuleTemplate"   # TODO à changer

class ModuleTemplate: # TODO nom à changer
    def __init__(self):
        self.input_queue = None     # données envoyées par le serveur
        self.output_queue = None    # données à envoyer au serveur
        # mettre autres attributs de la classe ici

    async def changer_queues(self, requete: dict):
        # ne pas toucher à cette fonction
        try:
            self.input_queue = requete["commande"]["input"]
            self.output_queue = requete["commande"]["output"]
        except Exception as e:
            print(f"{NOM_MODULE} changer_queues error : {e}")


    async def handle(self, requete):
        # mettre ici les traitements
        # requete est le la forme {"commande":{"type", "for", ...}, "data"}
        # note : lorsque le client se déconnecte, une requête de type reset est envoyée
        # pensez à utiliser await asyncio.to_thread pour les fonctions bloquantes







        # zone de fin
        # le code suivant est dans le cas où vous devez envoyer des données sur le serveur
        # on vérifie si l'utilisateur est toujours connecté (il a peut-être changé à cause des potentiels await)
        commande = websocketpeer.create_commande({"type":"ping"}, bytearray())  # mettre bytearray() si vous n'avez rien à mettre
        self.output_queue.put_nowait(commande)

    async def command_handler(self):
        # boucle asynchrone qui s'exécute à l'infini
        try:
            # ce bout de code va récupérer les messages reçus du serveur et les envoyer dans la fonction handle()
            # ne pas toucher
            while True:
                queue = websocketpeer.get_input_queue(NOM_MODULE)
                requete = await queue.get()
                if requete["commande"]["type"] == "new_queues":
                    await self.changer_queues(requete)
                else:
                    await self.handle(requete)

        finally:
            # mettre ici les choses à faire lors de la fermeture du programme
            pass

    async def boucle(self):
        # fonction avancée dédiée pour David et son lidar
        # il s'agit d'une fonction qui envoie des données au serveur sans requête reçue
        try:    # on met tout dans un try pour le finally de fin

            while True: # boucle principale
                await asyncio.sleep(1)  # en sec

                # TOUJOURS récupérer soit l'utilisateur (et vérifier s'il est connecté) soit la file d'envoi au début de la boucle, afin d'éviter les fuites de données
                # connecté veut dire que :
                # - l'utilisateur passé en paramètre est le même utilisateur que celui connecté au serveur actuellement (permet de savoir si l'utilisateur a changé entre temps ou s'est juste déconnecté)
                # - l'utilisateur a mis le bon pin
                utilisateur = websocketpeer.get_utilisateur_actuel()
                queue = self.output_queue
                if websocketpeer.est_utilisateur_connecte(utilisateur):
                    # mettre traitement lidar ici

                    donnees_lidar = bytes("sfjhfsjdfh", "utf-8")

                    # envoi de trucs au client
                    # l'envoi est divisé en deux parties : commande et data :
                    # - data est des octets bruts, taille infinie
                    # - commande est un dictionnaire avec des consignes dedans. Exemple : {"type":"moteur gauche", "puissance":0.8}
                    # commande a une taille limitée (64ko, ça reste élevé mais faut faire attention)

                    if websocketpeer.est_utilisateur_connecte(utilisateur): # dans cet exemple, la vérification n'est pas obligatoire car on utilise la queue du début
                        # c'est le même utilisateur qui est connecté, on continue
                        # pour créer une requête valide, on utilise websocketpeer.create_commande()
                        # il doit obligatoirement y avoir la clé 'type' dans le dictionnaire commande
                        requete = websocketpeer.create_commande({"type":"donnees_lidar"}, donnees_lidar)

                        # on envoie en récupérant la file d'envoi
                        queue.put_nowait(requete)

        finally:
            # mettre ici les choses à faire lors de la fermeture du programme
            # cela peut être dû à un crash ou à la fermeture du serveur
            pass


    def start(self):
        websocketpeer.add_io_queues(NOM_MODULE)
        self.tache_handler = asyncio.create_task(self.command_handler())
        self.tache_boucle = asyncio.create_task(self.boucle())


module_template = ModuleTemplate() # TODO nom à changer
