import time
import io
import picamera2
import asyncio
from communications.WebSocketPeer import websocketpeer

LIMITE_QUEUE_HAUTE = 5     # nombre d'images en attente d'envoi qui déclenche le freinage (valeur instantanée)
LIMITE_QUEUE_BASSE = 1     # on reprend la capture quand la file est redescendue à ce niveau,
                           # et on ne remonte les fps que si l'attente lissée reste sous cette valeur

FACTEUR_FREINAGE = 0.7     # le fps est multiplié par ce facteur à chaque backpressure
LISSAGE = 0.3              # poids de la mesure la plus récente dans la moyenne exponentielle

MAX_FPS = 60
MIN_FPS = 1

QUALITY = 70    # nombre entre 0 et 100. 100 est la meilleure qualité d'image

class Camera:
    # Classe permettant de gérer la caméra branchée en CSI

    def __init__(self):
        self.picam2 = picamera2.Picamera2()
        self.config = self.picam2.create_video_configuration(
            main={"size": (1920, 1080), "format": "RGB888"},
            controls={"FrameDurationLimits": (int((1/MAX_FPS)*1e6), int((1/MAX_FPS)*1e6))},
        )
        self.picam2.configure(self.config)
        self.picam2.options["quality"] = QUALITY

        self.fps = 30
        self.max_fps = MAX_FPS
        self.last_sleep = time.monotonic()  # équivalent à time.time() mais en un peu mieux

        self.attente_lissee = 0.0   # moyenne exponentielle de la taille de la file (sert à décider de remonter le fps)
        self.backpressure = False     # True tant qu'on laisse la file se vider
        self.calme = 0              # nombre d'images capturées de suite avec une file d'attente sous la limite basse

        # type handler doit uniquement contenir des fonctions async prenant en seul paramètre la requête
        self.type_handler = {"reset":self.reset, "set_fps_max":self.set_fps_max}

    def start_camera(self):
        self.picam2.start()

    def stop_camera(self):
        self.picam2.stop()

    def capture_and_get(self) -> bytes:
        buf = io.BytesIO()
        self.picam2.capture_file(buf, format="jpeg")
        return buf.getvalue()

    async def sleep(self):
        # attend le temps restant pour tenir le fps, en tenant compte du temps déjà passé (capture comprise)
        time_fps = 1 / self.fps
        temps_passe = time.monotonic() - self.last_sleep
        time_attente = max(0.0, time_fps - temps_passe)
        await asyncio.sleep(time_attente)
        self.last_sleep = time.monotonic()

    def reguler(self, attente: int) -> bool:
        # Met à jour le fps selon la taille de la file mesurée AVANT d'ajouter l'image.
        # Renvoie True si on doit capturer une image à ce tour, False si on la saute.

        self.attente_lissee = (1 - LISSAGE) * self.attente_lissee + LISSAGE * attente

        # version où on attend que ça se vide
        """
        if self.backpressure:
            if attente > LIMITE_QUEUE_BASSE:
                return False        # la file se vide encore, on ne capture pas
            self.backpressure = False # file vidée : on reprend, au fps réduit
            self.calme = 0

        elif attente >= LIMITE_QUEUE_HAUTE:
            # backpressure : réaction immédiate sur les fps
            self.fps = max(MIN_FPS, self.fps * FACTEUR_FREINAGE)
            self.backpressure = True
            self.calme = 0
            return False
        """

        # version où on vide tout
        if attente >= LIMITE_QUEUE_HAUTE:
            # backpressure : réaction immédiate sur les fps
            self.fps = max(MIN_FPS, round(self.fps * FACTEUR_FREINAGE))
            self.calme = 0

            # on vide la queue
            queue = websocketpeer.get_output_queue("camera")
            while not queue.empty():
                queue.get_nowait()

            # on reset l'attente (pour éviter de trigger plusieurs fois la condition)
            self.attente_lissee = 0

        # on remonte doucement (environ +1 fps par seconde calme)
        if self.attente_lissee < LIMITE_QUEUE_BASSE:
            self.calme += 1
            if self.calme >= self.fps:
                self.fps = min(self.max_fps, self.fps + 1)
                self.calme = 0
        else:
            self.calme = 0
        return True

    async def boucle(self):
        queue = websocketpeer.get_output_queue("camera")

        self.start_camera()

        try:
            while True:
                await self.sleep()

                if websocketpeer.connexion_active is None:
                    # personne de connecté : on ne capture pas et on repart d'un état propre
                    # note : on ne reset pas les fps
                    self.attente_lissee = 0.0
                    self.backpressure = False
                    self.calme = 0
                    continue

                if not self.reguler(queue.qsize()):
                    continue

                # TODO ajouter un vérificateur d'option activé
                image = await asyncio.to_thread(self.capture_and_get)  # dans un thread séparé car la capture est bloquante

                # on vérifie que le client est toujours connecté (il peut s'être déconnecté entre temps
                if websocketpeer.connexion_active is None:
                    continue

                try:
                    queue.put_nowait(websocketpeer.create_commande({"type":"camera_image"}, image))
                except asyncio.QueueFull:
                    print("Queue caméra pleine !")    # ne devrait pas arriver, la régulation freine bien avant

        finally:    # permet de gérer le stop lors du ctrl c (asyncio.CancelledError)
            self.stop_camera()
            self.picam2.close()

    async def reset(self, requete:dict):
        # note : on ne reset pas les fps
        self.attente_lissee = 0.0
        self.backpressure = False
        self.calme = 0

    async def set_fps_max(self, requete:dict):
        # il s'agit normalement d'une requête du client pour caler le débit à ses fps
        # les fps_max ne peuvent pas dépasser FPS_MAX
        new_fps = int(requete["commande"]["fps"])
        new_fps = max(new_fps, MIN_FPS)
        new_fps = min(new_fps, MAX_FPS)
        self.max_fps = new_fps

        # on change aussi les fps actuels, car reguler ne fait que les augmenter
        self.fps = min(self.max_fps, self.fps)

    async def command_handler(self):
        queue = websocketpeer.get_input_queue("camera")
        while True:
            requete = await queue.get()

            # on vérifie que la requete est valide
            if not (isinstance(requete, dict) and "commande" in requete.keys() and "data" in requete.keys() and isinstance(requete["commande"], dict) and "type" in requete["commande"].keys()):
                print(f"Caméra : requête invalide : {requete}")
                continue

            # traitement de la requête ici
            if requete["commande"]["type"] not in self.type_handler.keys():
                print(f"Caméra : type invalide : {requete}")
                continue

            await self.type_handler[requete["commande"]["type"]](requete)


    def start(self):
        websocketpeer.add_io_queues("camera")
        self.tache_boucle = asyncio.create_task(self.boucle())
        self.tache_command_hanler = asyncio.create_task(self.command_handler())

camera = Camera()