extends Node

var script_handler = load("res://scenes/test_zone/handlers.gd").new()

# macros
const PING_INTERVAL = 5
const TIMEOUT_TIME = 20

const TAILLE_PAQUET = 64 * 1024  # 65536 octets (64ko)
const LIMITE_HAUTE = 256 * 1024 # valeur de inbound et outbound buffer size


# variables
var socket = WebSocketPeer.new()

var last_ping_received = 0	# n'importe quel message reçu le réinitialise, pas que le ping
var last_ping_sent = 0

var type_handler = {"ping":ping}

var wait_queue = []	# liste des messages qui attendent une réponse
var next_id = 0	# id dans wait_queue
var liste_envoi = []	# éléments en attente d'envoi sur le réseau

var connected = false # égal à true si connecté
var connected_pin = false
var connecting = false # égal à true si en train de se conencter

var buffer_data = PackedByteArray()

var pin = "######"

# signals
signal reception_reponse(rep)	# émis lorsqu'une réponse est arrivée
signal connexion_on		# émis quand connexion établie
signal connexion_off(code:int)	# émis quand connexion perdue
signal connexion_fail	# émis quand échec de connexion
signal connexion_pin	# émis quand pin bon

func est_connecte():
	# returne true si le socket est connecté avec pin
	# note : normalement get_ready_state ne sert pas mais on le met quand même au cas où
	return socket.get_ready_state() == socket.STATE_OPEN and connected_pin
	
func est_commande_valide(commande:Dictionary) -> bool:
	# on vérifie si c'est un dictionnaire
	if commande is not Dictionary:
		push_error("commande n'est pas un dictionnaire. La commande était : %s" % str(commande))
		return false
	
	# on vérifie que la commande est valide
	if "type" not in commande.keys():
		push_error("la clé 'type' n'est pas présente dans la commande. La commande était : %s" % str(commande))
		return false
		
	var texte_envoi = JSON.stringify(commande)
	if len(texte_envoi.to_utf8_buffer()) > TAILLE_PAQUET:
		push_error("la taille de la commande dépasse la taille maximale de paquet, envisagez d'envoyer les données sous forme de bytes. La commande était : %s" % str(commande))
		return false
	return true

func est_requete_valide(requete:Dictionary) -> bool:
	# on vérifie si c'est un dictionnaire
	if requete is not Dictionary:
		push_error("requête n'est pas un dictionnaire. La requête était : %s" % str(requete))
		return false
	
	# on vérifie que la requête est valide
	if "commande" not in requete.keys():
		push_error("clé 'commande' manquante. La requête était : %s" % str(requete))
		return false
		
	if "data" not in requete.keys():
		push_error("clé 'data' manquante. La requête était : %s" % str(requete))
		return false
	
	if requete["data"] is not PackedByteArray:
		push_error("data n'est pas un PackedByteArray. La requête était : %s" % str(requete))
	
	if requete["commande"] is not Dictionary:
		push_error("la commande n'est pas un dictionnaire. La requête était : %s" % str(requete))
		return false
	
	return est_commande_valide(requete["commande"])
	
func add_module_for(commande:Dictionary, module_for:String):
	# ajoute un élément dans la commande qui spécifie pour quel module la commande est destinée
	commande["for"] = module_for
	
func send_and_receive(requete:Dictionary):
	# renvoie null si problème survenu, sinon renvoie un dictionnaire de la forme {"commande":{"type"}, "data"}
	# fonction à utiliser avec await
	# laisser module_for vide pour une requête destinée au serveur en lui-même
	# note : on doit être sûr qu'une réponse sera transmise, sinon tout sera bloqué
	if not est_requete_valide(requete):
		push_error("requête invalide")
		return null
	
	if socket.get_ready_state() != socket.STATE_OPEN:
		push_error("déconnecté")
		return null
		
	# on ajoute l'id dans la liste d'envoi
	var id = next_id
	next_id = next_id + 1
	wait_queue.append(id)
	
	while(wait_queue[0]) != id:
		await reception_reponse
		if socket.get_ready_state() != socket.STATE_OPEN:
			# déconnecté entre temps, on annule l'attente
			wait_queue.erase(id)
			print("annulation d'attente, id : %d" % id)
			return null
			
		if len(wait_queue) == 0:	# n'est pas censé arriver, à moins que le serveur n'envoie une réponse sans requête
			push_error("wait_queue vide ! Le serveur a probablement envoyé une réponse fantôme")
	
	# c'est notre tour
	send(requete)
	var rep = await reception_reponse	# IMPORTANT : le serveur doit avoir supprimé l'id de la file juste avant d'emettre le signal
	# on attend pour éviter de faire le traitement pendant le budget du client
	await get_tree().process_frame
	return rep

func receptionner(element):
	# fonction à utiliser pour les réponses de send_and_receive
	# si problème, element doit être à null
	wait_queue.pop_at(0)
	reception_reponse.emit(element)
	
func send(requete:Dictionary):
	# requete est un dictionnaire de requête
	if not est_requete_valide(requete):
		return
	
	if socket.get_ready_state() != socket.STATE_OPEN:
		push_error("deconnecté")
		return
	
	var commande = requete["commande"]
	var data = requete["data"]
		
	# on divise data
	var taille_data = data.size()
	for offset in range(0, taille_data, TAILLE_PAQUET):
		liste_envoi.append(data.slice(offset, mini(offset + TAILLE_PAQUET, taille_data)))
	
	# on envoie en dernier la commande
	liste_envoi.append(JSON.stringify(commande))
	
func ping(data):
	print("ping reçu")
	pass

func init_socket():
	socket.inbound_buffer_size = LIMITE_HAUTE
	socket.outbound_buffer_size = LIMITE_HAUTE

func on_connected():
	# on envoie le pin
	var rep = await send_and_receive(create_requete({"type":"try_pin", "pin":pin}, PackedByteArray()))
	if not rep:
		print("échec de la négociation du pin")
		return
	if rep["commande"]["rep"] != "good":
		push_error("rep pas à good")
		return
	
	# on envoie le signal de connexion pin
	connexion_pin.emit()
	connected_pin = true
	
func _ready():
	init_socket()
	connexion_on.connect(on_connected)
	se_connecter("123456")
	
func se_connecter(pin_connexion:String):
	if socket.get_ready_state() != socket.STATE_CLOSED:
		push_error("socket déjà en mode connecté")
		return
	pin = pin_connexion
	socket.connect_to_url("ws://192.168.1.56:25565")
	connecting = true
	connected_pin = false
	last_ping_received = Time.get_ticks_msec()

func create_requete(commande:Dictionary, data:PackedByteArray):
	# fonction qui crée un dictionnaire pouvant être envoyé vers le serveur
	# renvoie null si invalide
	# équivalent à create_commande côté serveur
	if not (commande is Dictionary and data is PackedByteArray):
		push_error("commande ou data invalide, commande=%s, data=%s" % [str(commande), str(data)])
		return null

	# fonction qui renvoie une commande valide à envoyer aux modules
	if not "type" in commande.keys():
		push_error("la clé 'type' n'est pas dans la commande : %s" % str(commande))
		return null
	return {"commande":commande, "data":data}
	
func check_timeout():
	# fonction qui envoie automatiquement des ping et repère les timeout
	var state = socket.get_ready_state()
	if state == WebSocketPeer.STATE_OPEN:
		if (Time.get_ticks_msec() - last_ping_sent) / 1000.0 > PING_INTERVAL:	# 1000.0 pour éviter division entière
			# on envoie un ping
			send(create_requete({"type":"ping"}, PackedByteArray()))
			last_ping_sent = Time.get_ticks_msec()
		
		# on check le timeout
		if (Time.get_ticks_msec() - last_ping_received) / 1000.0 > TIMEOUT_TIME:
			print("timeout déclenché")
			socket.close()
			return
			
func _process(delta: float) -> void:
	# on calcule le budget de temps
	var budget_temps = (1 / Engine.get_frames_per_second()) * 0.1 # en sec
	var debut = Time.get_ticks_usec()
	
	while(Time.get_ticks_usec() - debut < budget_temps * 1e6):
		socket.poll()
		check_timeout()
		var finished = 0	# on s'arrête si égal à deux (plus rien au niveau lecture et écriture)
		var state = socket.get_ready_state()
		
		if state == WebSocketPeer.STATE_OPEN:
			if not connected:
				connexion_on.emit()
				# on reset le temps du dernier ping
				last_ping_received = Time.get_ticks_msec()
				connected = true
				
			#while socket.get_available_packet_count():
			if not socket.get_available_packet_count():
				# il n'y a pas de paquets dispo
				finished += 1
			else:
				last_ping_received = Time.get_ticks_msec()
				#check_timeout()
				var paquet = socket.get_packet()
				if socket.was_string_packet():
					# c'est du texte
					
					# normalement c'est du json
					paquet = paquet.get_string_from_utf8()
					var data = JSON.parse_string(paquet)
					if not data:
						push_error("parsing JSON échoué. Message : %s" % paquet)
						# on ferme la connexion
						socket.close(1008, "Parsing JSON échoué")
						#break
						#continue
					
					# on fait quelques vérifications de conformité
					elif data is not Dictionary:
						push_error("data n'est pas un dictionnaire. Message : %s" % paquet)
						socket.close(1008, "data n'est pas un dictionnaire")
						
					elif "type" not in data.keys():
						push_error("la clé 'type' est absente. Message : %s" % paquet)
						socket.close()
						#break
						#continue
					
					# on check si c'est une réponse à une demande (send_and_receive)
					elif "rep" in data.keys():
						# on vérifie s'il y a bien une attente
						if len(wait_queue) == 0:
							push_error("une réponse a été reçue, mais aucune attente n'est en cours")
						else:
							receptionner({"commande": data, "data": buffer_data.duplicate()})
						buffer_data.clear()	# on clear le buffer même si on attend pas de réponse, pour ne pas contaminer les requêtes suivantes
								
					elif data["type"] not in type_handler.keys():
						push_error("le type demandé n'est pas présent dans type_handler. Message : %s" % paquet)
						socket.close(1008, "type inconnu")
						#break
						#continue
					
					else:
						type_handler[data["type"]].call({"commande": data, "data": buffer_data.duplicate()})
						
						buffer_data.clear()
				else:
					# c'est des bytes
					buffer_data.append_array(paquet)
			
			# on regarde s'il y a des trucs à envoyer
			if len(liste_envoi) == 0:
				finished += 1
			else:
				var element_envoi = liste_envoi.pop_at(0)
				var resultat
				if element_envoi is String:
					resultat = socket.send_text(element_envoi)
				else:
					resultat = socket.send(element_envoi)
				if resultat != OK: #== ERR_OUT_OF_MEMORY:
					# problème d'envoi, on attend la prochaine itération et frame
					print("échec d'envoi : %s" % error_string(resultat))
					liste_envoi.insert(0, element_envoi)
					finished += 1
					
		elif state == WebSocketPeer.STATE_CLOSED:
			var code = socket.get_close_code()
			var reason = socket.get_close_reason()
			if not connected and not connecting:
				return
			
			if connected:
				connexion_off.emit(code)
			elif connecting:
				connexion_fail.emit()
			connected = false
			connecting = false
			
			print("WebSocket fermé, code : %d, raison : %s. Propre: %s" % [code, reason, code != -1])
			
			# on reset différents trucs
			next_id = 0
			
			# on appelle une seule fois le signal, tous les éléments en attente vont s'arrêter
			if len(wait_queue) != 0:
				receptionner(null)	# le await de send_and_receive s'exécute normalement immédiatement après avoir reçu le signal, donc c'est bien nettoyé
			
			liste_envoi.clear()
			buffer_data.clear()
			wait_queue.clear()
			break
			
		elif state == WebSocketPeer.STATE_CLOSING:
			# on continue de poll pour atteindre une fermeture propre
			connected_pin = false
			break
		elif state == WebSocketPeer.STATE_CONNECTING:
			break
			
		if finished == 2:
			break
	
