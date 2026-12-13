import time
import io
import picamera2
import asyncio
from communications.WebSocketPeer import websocketpeer

LIMITE_QUEUE_HAUTE = 5     # nombre d'images en attente d'envoi qui déclenche le freinage (valeur instantanée)
LIMITE_QUEUE_BASSE = 1     # on reprend la capture quand la file est redescendue à ce niveau,
                           # et on ne remonte les fps que si l'attente lissée reste sous cette valeur

FACTEUR_FREINAGE = 0.7     # le fps / quality est multiplié par ce facteur à chaque backpressure
LISSAGE = 0.3              # poids de la mesure la plus récente dans la moyenne exponentielle

MAX_FPS = 60
MIN_FPS = 1

MAX_QUALITY = 80    # nombre entre 0 et 100. 100 est la meilleure qualité d'image
# note : max_quality doit être assez petit de manière à ce que les fps max soient accessibles à cette qualité
#(sinon en mode "quality", l'augmentation de la qualité risque de faire baisser les fps)
MIN_QUALITY = 20

class Camera:
    # Classe permettant de gérer la caméra branchée en CSI

    def __init__(self):
        self.picam2 = picamera2.Picamera2()
        self.config = self.picam2.create_video_configuration(
            main={"size": (1280, 720), "format": "RGB888"},
            #main={"size": (1920, 1080), "format": "RGB888"},
            controls={"FrameDurationLimits": (int((1/MAX_FPS)*1e6), int((1/MAX_FPS)*1e6))},
        )
        self.picam2.configure(self.config)
        self.change_quality(MAX_QUALITY)

        self.table_backpressure_priority = {0:"fps", 1:"quality"}
        self.backpressure_priority = 1  # détermine qui des fps ou de la qualité sera baissée en premier en cas de backpressure

        self.fps = 30   # vitesse de boucle et d'envoi voulu
        self.max_fps_client = MAX_FPS   # fps max demandé par le client
        self.max_fps_rpi = MAX_FPS    # fps max pouvant gérer le rpi (égal aux fps équivalent à 90% de la durée de durée boucle)
        self.duree_boucle = None # temps moyen de traitement d'un tour de boucle

        self.quality = MAX_QUALITY
        self.max_quality_client = MAX_QUALITY

        self.last_sleep = time.monotonic()  # équivalent à time.time() mais en un peu mieux

        self.attente_lissee = 0.0   # moyenne exponentielle de la taille de la file (sert à décider de remonter le fps)
        self.backpressure = False     # True tant qu'on laisse la file se vider
        self.calme = 0              # nombre d'images capturées de suite avec une file d'attente sous la limite basse

        # type handler doit uniquement contenir des fonctions async prenant en seul paramètre la requête
        self.type_handler = {"new_queues":self.changer_queues, "reset":self.reset, "set_fps_max":self.set_fps_max, "set_backpressure_priority": self.set_backpressure_priority, "set_quality_max":self.set_quality_max}

        self.capture = None   # contient la tâche de capture

        self.input_queue = None
        self.output_queue = None

    async def changer_queues(self, requete:dict):
        try:
            self.input_queue = requete["commande"]["input"]
            self.output_queue = requete["commande"]["output"]
        except Exception as e:
            print(f"Caméra changer_queues error : {e}")

    async def set_backpressure_priority(self, requete: dict):
        nom = requete["commande"].get("priority")
        for cle, valeur in self.table_backpressure_priority.items():
            if valeur == nom:
                self.backpressure_priority = cle
                self.recalcul_debit()
                return
        print(f"Caméra : priorité invalide : {requete}")

    def recalcul_debit(self):
        # fonction qui remet les fps et la qualité à leur maximum, en vue que réguler baisse le bon paramètre (fps ou qualité)
        # utile quand l'utilisateur a changé de priorité de backpressure
        self.fps = self.get_max_fps_effectif()
        self.change_quality(min(MAX_QUALITY, self.max_quality_client))

    async def set_quality_max(self, requete:dict):
        # requête du client pour définir une qualité max (paramètre pour l'utilisateur)
        try:
            new_quality = int(requete["commande"]["quality"])
            new_quality = max(new_quality, MIN_QUALITY)
            new_quality = min(new_quality, MAX_QUALITY)
            self.max_quality_client = new_quality

            # on change aussi la qualité actuelle, car reguler ne fait que les augmenter
            self.change_quality(min(self.max_quality_client, self.quality))

            # TODO potentiellement mettre directement la quality au maximum (car évènement rare venant directement de l'utilisateur)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"set_quality_max error : {e}")

    async def set_fps_max(self, requete:dict):
        # il s'agit normalement d'une requête du client pour caler le débit à ses fps
        # les fps_max ne peuvent pas dépasser FPS_MAX
        new_fps = int(requete["commande"]["fps"])
        new_fps = max(new_fps, MIN_FPS)
        new_fps = min(new_fps, MAX_FPS)
        self.max_fps_client = new_fps

        # on change aussi les fps actuels, car reguler ne fait que les augmenter
        self.fps = min(self.max_fps_client, self.fps)

    def change_quality(self, new_quality:int):
        if not isinstance(new_quality, int):
            raise ValueError(f"new_quality n'est pas un int : {new_quality}")
        if not (0<=new_quality<=100):
            raise ValueError(f"new_quality n'est pas compris entre 0 et 100 : {new_quality}")

        self.quality = new_quality
        self.picam2.options["quality"] = new_quality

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

    def get_max_fps_effectif(self):
        # retourne le minimum entre les fps max rpi, le client et le maximum configuré
        return min(self.max_fps_rpi, self.max_fps_client, MAX_FPS)

    def reguler(self, attente: int) -> bool:
        # Met à jour le fps selon la taille de la file mesurée AVANT d'ajouter l'image.
        # Renvoie True si on doit capturer une image à ce tour, False si on la saute.

        self.attente_lissee = (1 - LISSAGE) * self.attente_lissee + LISSAGE * attente

        fps_max_effectif = self.get_max_fps_effectif()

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
            # backpressure : réaction immédiate sur les fps ou la quality
            priority = self.table_backpressure_priority[self.backpressure_priority]
            #print("backpressure caméra")
            if priority == "fps":
                if self.fps == MIN_FPS:
                    # les fps sont déjà au minimum, on baisse la qualité à la place
                    self.change_quality(max(MIN_QUALITY, round(self.quality * FACTEUR_FREINAGE)))
                else:
                    self.fps = max(MIN_FPS, round(self.fps * FACTEUR_FREINAGE))
            else:
                if self.quality == MIN_QUALITY:
                    # la qualité est déjà au minimum, on baisse les fps à la place
                    self.fps = max(MIN_FPS, round(self.fps * FACTEUR_FREINAGE))
                else:
                    self.change_quality(max(MIN_QUALITY, round(self.quality * FACTEUR_FREINAGE)))
            self.calme = 0

            # on vide la queue
            while not self.output_queue.empty():
                self.output_queue.get_nowait()

            # on reset l'attente (pour éviter de trigger plusieurs fois la condition)
            self.attente_lissee = 0

        # on remonte doucement (environ +1 fps/quality par seconde calme)
        if self.attente_lissee < LIMITE_QUEUE_BASSE:
            self.calme += 1
            if self.calme >= self.fps:
                # on détermine si on augmente les fps ou la quality
                priority = self.table_backpressure_priority[self.backpressure_priority]
                if priority == "quality":
                    # les fps sont protégés, donc on les remonte en priorité
                    if self.fps >= fps_max_effectif:
                            
                        # les fps sont au maximum, donc on augmente la qualité
                        # (note : si les fps actuels sont proches de la limite du rpi, augmenter la qualité peut faire baisser les fps)
                        # on augmente donc la qualité seulement si la capacité du rpi dépasse d'au moins 5% les fps max
                        cible = min(self.max_fps_client, MAX_FPS)
                        if self.max_fps_rpi >= 1.05 * cible:
                            self.change_quality(min(self.max_quality_client, self.quality + 2))
                    else:
                        self.fps = min(fps_max_effectif, self.fps + 1)
                else:
                    if self.quality >= self.max_quality_client:
                        # la qualité est déjà au maximum, on augmente les fps
                        self.fps = min(fps_max_effectif, self.fps + 1)
                    else:
                        self.change_quality(min(self.max_quality_client, self.quality + 2))
                self.calme = 0
        else:
            self.calme = 0
        return True

    async def boucle(self):
        self.start_camera()
        print("Caméra démarrée")

        try:
            while True:
                #print("fps_max : " + str(self.fps))
                #print("quality : " + str(self.quality))
                #print(self.max_fps_client)
                utilisateur = websocketpeer.get_utilisateur_actuel()
                await self.sleep()

                debut = time.monotonic()    # début du calcul de fps_max_rpi
                if not websocketpeer.est_utilisateur_connecte(utilisateur):
                    # personne de connecté : on ne capture pas et on repart d'un état propre
                    self.attente_lissee = 0.0
                    self.backpressure = False
                    self.calme = 0
                    continue

                if not self.reguler(self.output_queue.qsize()):
                    continue

                # TODO ajouter un vérificateur d'option activé
                self.capture = asyncio.create_task(asyncio.to_thread(self.capture_and_get)) # dans un thread séparé car la capture est bloquante
                #self.capture = asyncio.to_thread(self.capture_and_get)
                await asyncio.shield(self.capture)
                image = self.capture.result()

                # on vérifie que le client est toujours connecté (il peut s'être déconnecté entre temps)
                if not websocketpeer.est_utilisateur_connecte(utilisateur):
                    continue

                try:
                    self.output_queue.put_nowait(websocketpeer.create_commande({"type":"camera_image"}, image))
                except asyncio.QueueFull:
                    print("Queue caméra pleine !")    # ne devrait pas arriver, la régulation freine bien avant
                self.capture = None

                # calcul de fps_max_rpi
                duree = time.monotonic() - debut
                if self.duree_boucle is None:
                    self.duree_boucle = duree
                else:
                    self.duree_boucle = self.duree_boucle * 0.9 + duree * 0.1 # moyenne exponentielle
                    self.max_fps_rpi = round(max(MIN_FPS, 0.9/self.duree_boucle))

                # on change aussi les fps actuels, car reguler ne fait que les augmenter
                self.fps = max(MIN_FPS, min(self.fps, self.max_fps_rpi))

        finally:    # permet de gérer le stop lors du ctrl c (asyncio.CancelledError)
            print("fermeture Camera en cours")
            if self.capture is not None:
                await asyncio.wait([self.capture], timeout=5)
            self.stop_camera()
            self.picam2.close()
            print("Camera fermée")

    async def reset(self, requete:dict):
        # note : on ne reset pas les fps
        self.attente_lissee = 0.0
        self.backpressure = False
        self.calme = 0
        self.max_fps_client = MAX_FPS
        self.max_quality_client = MAX_QUALITY
        self.backpressure_priority = 0
        self.recalcul_debit()

    async def command_handler(self):
        while True:
            requete = await self.input_queue.get()

            # on vérifie que la requete est valide
            if not (isinstance(requete, dict) and "commande" in requete.keys() and "data" in requete.keys() and isinstance(requete["commande"], dict) and "type" in requete["commande"].keys()):
                print(f"Caméra : requête invalide : {requete}")
                continue

            # traitement de la requête ici
            if requete["commande"]["type"] not in self.type_handler.keys():
                print(f"Caméra : type invalide : {requete}")
                continue

            try:
                await self.type_handler[requete["commande"]["type"]](requete)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"Camera : erreur survenue lors de la requête : {requete}.\nLe message d'erreur est : {e}")


    def start(self):
        self.input_queue, self.output_queue = websocketpeer.add_io_queues("camera")
        self.tache_boucle = asyncio.create_task(self.boucle())
        self.tache_command_hanler = asyncio.create_task(self.command_handler())

camera = Camera()
