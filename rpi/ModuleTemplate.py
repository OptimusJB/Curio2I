from communications.WebSocketPeer import websocketpeer
import asyncio

class ModuleTemplate: # TODO nom à changer
    def __init__(self):
        # mettre attributs de la classe ici
        pass

    async def handle(self, requete):
        # on commence la fonction par récupérer l'utilisateur actuellement connecté
        utilisateur = websocketpeer.get_utilisateur_actuel()

        # mettre ici les traitements
        # requete est le la forme {"commande":{"type", "for", ...}, "data"}
        # note : lorsque le client se déconnecte, une requête de type reset est envoyée
        # pensez à utiliser asyncio.to_thread pour les fonctions bloquantes







        # zone de fin
        # le code suivant est dans le cas où vous devez envoyer des données sur le serveur
        # on vérifie si l'utilisateur est toujours connecté (il a peut-être changé à cause des potentiels await)
        if websocketpeer.est_utilisateur_connecte(utilisateur):
            commande = websocketpeer.create_commande({"type":"ping"}, bytearray())  # mettre bytearray() si vous n'avez rien à mettre
            queue = websocketpeer.get_output_queue("ModuleTemplate") # TODO nom à changer
            queue.put_nowait(commande)

    async def command_handler(self):
        # boucle asynchrone qui s'exécute à l'infini
        try:
            # ce bout de code va récupérer les messages reçus du serveur et les envoyer dans la fonction handle()
            while True:
                queue = websocketpeer.get_input_queue("ModuleTemplate") # TODO nom à changer
                requete = await queue.get()
                await self.handle(requete)

        finally:
            # mettre ici les choses à faire lors de la fermeture du programme
            pass

    async def boucle(self):
        # fonction avancée dédiée pour David et son lidar
        # il s'agit d'une fonction qui envoie des données au serveur sans requête reçue
        try:    # on met tout dans un try pour le finally de fin

            while True: # boucle principale
                # TOUJOURS récupérer l'utilisateur au début de la boucle et vérifier s'il est connecté
                # connecté veut dire que :
                # - l'utilisateur passé en paramètre est le même utilisateur que celui connecté au serveur actuellement (permet de savoir si l'utilisateur a changé entre temps ou s'est juste déconnecté)
                # - l'utilisateur a mis le bon pin
                utilisateur = websocketpeer.get_utilisateur_actuel()
                if websocketpeer.est_utilisateur_connecte(utilisateur):
                    # mettre traitement lidar ici

                    donnees_lidar = bytes("sfjhfsjdfh", "utf-8")

                    # envoi de trucs au client
                    # l'envoi est divisé en deux parties : commande et data :
                    # - data est des octets bruts, taille infinie
                    # - commande est un dictionnaire avec des consignes dedans. Exemple : {"type":"moteur gauche", "puissance":0.8}
                    # commande a une taille limitée (64ko, ça reste élevé mais faut faire attention)

                    # avant d'envoyer quelque chose au client, il faut TOUJOURS vérifier s'il est connecté, et que l'utilisateur n'a pas changé entre temps à cause des await
                    if websocketpeer.est_utilisateur_connecte(utilisateur):
                        # c'est le même utilisateur qui est connecté, on continue
                        # pour créer une requête valide, on utilise websocketpeer.create_commande()
                        # il doit obligatoirement y avoir la clé 'type' dans le dictionnaire commande
                        requete = websocketpeer.create_commande({"type":"donnees_lidar"}, donnees_lidar)

                        # on envoie en récupérant la file d'envoi
                        queue = websocketpeer.get_output_queue("ModuleTemplate")    # TODO nom à changer
                        queue.put_nowait(requete)

        finally:
            # mettre ici les choses à faire lors de la fermeture du programme
            # cela peut être dû à un crash ou à la fermeture du serveur
            pass


    def start(self):
        websocketpeer.add_io_queues("ModuleTemplate")   # TODO nom à changer
        self.tache_boucle = asyncio.create_task(self.command_handler())
        self.tache_boucle = asyncio.create_task(self.boucle())


module_template = ModuleTemplate() # TODO nom à changer
