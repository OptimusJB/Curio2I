import time
import picamera2
import os
import asyncio
from communications.WebSocketPeer import websocketpeer

LIMITE_QUEUE_HAUTE = 5    # nombre d'images maximum en attente d'envoi en moyenne, arrêt si on attend ce stade
LIMITE_QUEUE_BASSE = 1     # nombre d'images maximum en moyenne en attente pour désactiver l'arrêt

MAX_FPS = 60
MIN_FPS = 1

class Camera:
    # Classe permettant de gérer la caméra branchée en CSI

    def __init__(self):
        self.picam2 = picamera2.Picamera2()
        self.config = self.picam2.create_still_configuration(main={"size": (1920, 1080)})
        self.picam2.configure(self.config)

        self.fps = 30
        self.last_sleep = time.time()
        self.moyenne_attente = []
        self.taille_moyenne = 30

    def maj_attente(self, new_val:int):
        while len(self.moyenne_attente) >= self.taille_moyenne:
            self.moyenne_attente.pop(0)
        self.moyenne_attente.append(new_val)

    def get_moyenne(self):
        if len(self.moyenne_attente) != self.taille_moyenne:
            return None
        return sum(self.moyenne_attente) / len(self.moyenne_attente)

    def clear_moyenne(self):
        self.moyenne_attente = []

    def start(self):
        self.picam2.start()

    def stop(self):
        self.picam2.stop()

    def capture(self):
        self.picam2.capture_file("frame.jpg")

    def get_last_frame(self):
        if not "frame.jpg" in os.listdir():
            return None
        fichier = open("frame.jpg", "rb")
        data = fichier.read()
        fichier.close()
        return data

    async def sleep(self):
        # delta est le temps à la fin du dernie du dernier sleep
        time_fps = 1/self.fps
        temps_passe = time.time() - self.last_sleep
        time_attente = max(0.0, time_fps - temps_passe)
        await asyncio.sleep(time_attente)
        self.last_sleep = time.time()

    def capture_and_get(self):
        self.capture()
        return self.get_last_frame()

    async def boucle(self):
        self.start()
        websocketpeer.send_queue["camera"] = asyncio.Queue()
        backpressure = False

        try:
            while True:
                await self.sleep()
                self.maj_attente(websocketpeer.send_queue["camera"].qsize())

                websocket = websocketpeer.connexion_active
                if websocket is not None:
                    # on vérifie la backpressure
                    moyenne = self.get_moyenne()
                    if moyenne is not None:
                        if moyenne > LIMITE_QUEUE_HAUTE:
                            # on active la backpressure, on supprime toutes les images en attente
                            backpressure = True

                        elif moyenne < LIMITE_QUEUE_BASSE:
                            # on augmente un peu les fps
                            self.fps = min(self.fps + 2, MAX_FPS)
                            self.clear_moyenne()

                    if backpressure:
                        if websocketpeer.send_queue["camera"].qsize() < LIMITE_QUEUE_BASSE:
                            # la taille de la queue a baissé, on relance mais avec un fps plus bas
                            self.fps = max(self.fps - 10, MIN_FPS)
                            self.clear_moyenne()
                            backpressure = False
                        continue

                    # le websocket est connecté, on envoie directement les données TODO ajouter un vérificateur d'option activé
                    image = await asyncio.to_thread(self.capture_and_get) # on exécute dans un thread séparé car la capture est bloquante

                    # on envoie l'image
                    await websocketpeer.send_queue["camera"].put(image)

        finally:    # permet de gérer le stop lors du ctrl c (asyncio.CancelledError)
            self.stop()