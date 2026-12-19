import os
import json

FICHIER_SAVE = "save.txt"

class Save:
    # classe permettant de stocker et récupérer des infos sur le disque
    # Mettez des trucs compatibles json svp

    def __init__(self):
        self.lock_file = False
        self.charger_save()

    def charger_save(self):
        self.save = {"pin": "123456"}

        self.lock_file = False
        if FICHIER_SAVE in os.listdir():
            try:
                fichier = open(FICHIER_SAVE, "r")
                fichier_read = fichier.read()
                fichier.close()
            except:
                print(f"Erreur lors de l'ouverture du fichier {FICHIER_SAVE}")
                print("Afin de ne pas perdre les données à l'intérieur, les nouvelles données ne seront pas enregistrées")
                self.lock_file = True
                return
            try:
                save_stock = json.loads(fichier_read)
            except json.JSONDecodeError:
                print(f"le contenu du fichier {FICHIER_SAVE} n'est pas du JSON")
                return

            if not isinstance(save_stock, dict):
                print(f"le contenu du fichier {FICHIER_SAVE} n'est pas un dictionnaire")
                return

            for cle, valeur in save_stock.items():
                self.save[cle] = valeur

    def ecrire(self) -> bool:
        # enregistre le contenu de save dans le fichier
        if self.lock_file:
            return False

        try:
            fichier = open(FICHIER_SAVE, "w")
            fichier.write(json.dumps(self.save))
            fichier.close()
        except Exception as e:
            print(f"Erreur lors de la sauvegarde du fichier {FICHIER_SAVE} : {e}")
            return False
        return True

    def is_exist(self, cle):
        # renvoie True si la clé existe dans la save
        return cle in self.save.keys()

    def get_save(self, cle):
        # renvoie la valeur liée à la clé dans la save
        # renvoie None si pas trouvé
        if cle not in self.save.keys():
            return None
        return self.save[cle]

    def set_save(self, cle, valeur, autosave=True) -> bool:
        # change la valeur liée à la clé dans la save
        # si autosave, ça sauvegarde aussi sur le fichier
        self.save[cle] = valeur
        if autosave:
            return self.ecrire()
        return True


save = Save()
