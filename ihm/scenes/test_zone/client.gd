extends Node

var script_handler = load("res://scenes/test_zone/handlers.gd").new()

# macros
const PING_INTERVAL = 5
const TIMEOUT_TIME = 20

const TAILLE_PAQUET = 64 * 1024  # 65536 octets (64ko)
const LIMITE_HAUTE = 256 * 1024 # activation backpressure (également la valeur de inbound et outbound buffer size)
const LIMITE_BASSE = 64 * 1024 # désactivation backpressure


# variables
var socket = WebSocketPeer.new()

var last_ping_received = 0	# n'importe quel message reçu le réinitialise, pas que le ping
var last_ping_sent = 0

var type_handler = {"ping":ping}

var wait_queue = []	# liste des messages qui attendent une réponse
var next_id = 0	# id dans wait_queue
var liste_envoi = []	# éléments en attente d'envoi sur le réseau

var connected = false # égal à true si connecté
var connecting = false # égal à true si en train de se conencter

# signals
signal reception_reponse	# émis lorsqu'une réponse est arrivée
signal connexion_on
signal connexion_off
signal connexion_fail

func est_commande_valide(commande:Dictionary) -> bool:
	# on vérifie que la commande est valide
	if "type" not in commande.keys():
		push_error("la clé 'type' n'est pas présente dans la commande. La commande était : %s" % str(commande))
		return false
		
	var texte_envoi = JSON.stringify(commande)
	if len(texte_envoi.to_utf8_buffer()) > TAILLE_PAQUET:
		push_error("la taille de la commande dépasse la taille maximale de paquet, envisagez d'envoyer les données sous forme de bytes. La commande était : %s" % str(commande))
		return false
	return true
	
func send_and_receive(commande:Dictionary):
	# renvoie null si problème survenu, sinon renvoie un dictionnaire de la forme {"commande":{"type"}, "data"}
	# fonction à utiliser avec await
	# laisser module_for vide pour une requête destinée au serveur en lui-même
	# note : on doit être sûr qu'une réponse sera transmise, sinon tout sera bloqué
	if not est_commande_valide(commande):
		return
	
	# on ajoute l'id dans la liste d'envoi
	var id = next_id
	next_id = next_id + 1
	wait_queue.append(id)
	
	while(wait_queue[0]) != id:
		await reception_reponse
		if len(wait_queue) == 0:	# n'est pas censé arriver, à moins que le serveur n'envoie une réponse sans requête
			push_error("wait_queue vide ! Le serveur a probablement envoyé une réponse fantôme")
	
	# c'est notre tour
	send(commande)
	var rep = await reception_reponse	# IMPORTANT : le serveur doit avoir supprimé l'id de la file juste avant d'emettre le signal
	# on attend pour éviter de faire le traitement pendant le budget du client
	await get_tree().process_frame
	return rep

func receptionner(element):
	# fonction à utiliser pour les réponses de send_and_receive
	# si problème, element doit être à null
	wait_queue.pop_at(0)
	reception_reponse.emit(null)
	
func send(element):
	# element est sois un dictionnaire, sois des bytes
	if element is Dictionary:
		if not est_commande_valide(element):
			return
		# on envoie
		liste_envoi.append(JSON.stringify(element))
		
	elif element is PackedByteArray:
		# on divise l'élément
		var i := 0
		var taille_element = element.size()
		for offset in range(0, taille_element, TAILLE_PAQUET):
			liste_envoi.append(element.slice(offset, mini(offset + TAILLE_PAQUET, taille_element)))
			i += 1
	else:
		push_error("l'élément à envoyer n'est ni un json ni des bytes. L'élément était : %s" % str(element))

func ping(data):
	print("ping reçu")
	pass

func init_socket():
	socket.inbound_buffer_size = LIMITE_HAUTE
	socket.outbound_buffer_size = LIMITE_BASSE
	
func _ready():
	init_socket()
	se_connecter()
	
func se_connecter():
	if socket.get_ready_state() != socket.STATE_CLOSED:
		push_error("socket déjà en mode connecté")
		return
	socket.connect_to_url("ws://localhost:25565")
	connecting = true
	last_ping_received = Time.get_ticks_msec()
	
func check_timeout():
	# fonction qui envoie automatiquement des ping et repère les timeout
	var state = socket.get_ready_state()
	if state == WebSocketPeer.STATE_OPEN:
		if (Time.get_ticks_msec() - last_ping_sent) / 1000 > PING_INTERVAL:
			# on envoie un ping
			socket.send_text(JSON.stringify({"type":"ping"}))
			last_ping_sent = Time.get_ticks_msec()
		
		# on check le timeout
		if (Time.get_ticks_msec() - last_ping_received) / 1000 > TIMEOUT_TIME:
			print("timeout déclenché")
			socket.close()
			return
			
func _process(delta: float) -> void:
	# on calcule le budget de temps
	var budget_temps = (1 / Engine.get_frames_per_second()) * 0.1 # en sec
	var debut = Time.get_ticks_usec()
	
	while(Time.get_ticks_usec() - debut < budget_temps * 1e-6):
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
						socket.close()
						#break
						continue
					
					# on fait quelques vérifications de conformité
					if "type" not in data.keys():
						push_error("la clé 'type' est absente. Message : %s" % paquet)
						socket.close()
						#break
						continue
						
					if data["type"] not in type_handler.keys():
						push_error("le type demandé n'est pas présent dans type_handler. Message : %s" % paquet)
						socket.close()
						#break
						continue
					
					# on appelle la fonction correspondante
					type_handler[data["type"]].call(data)
				else:
					# c'est des bytes
					pass
			
			# on regarde s'il y a des trucs à envoyer
			if len(liste_envoi) == 0:
				finished += 1
			else:
				var element_envoi = liste_envoi.pop_at(0)
				if element_envoi is String:
					socket.send_text(element_envoi)
				else:
					socket.send(element_envoi)
					
		elif state == WebSocketPeer.STATE_CLOSED:
			if not connected and not connecting:
				return
			
			if connected:
				connexion_off.emit()
			elif connecting:
				connexion_fail.emit()
			connected = false
			connecting = false
			var code = socket.get_close_code()
			var reason = socket.get_close_reason()
			print("WebSocket fermé, code : %d, raison : %s. Propre: %s" % [code, reason, code != -1])
			
			# on reset différents trucs
			next_id = 0
			liste_envoi.clear()
			
			# on appelle plusieurs fois le signal reception_reponse pour vider la file d'attente de réponse
			while(len(wait_queue)) != 0:
				receptionner(null)	# le await de send_and_receive s'exécute normalement immédiatement après avoir reçu le signal, donc c'est bien nettoyé
			break
			
		elif state == WebSocketPeer.STATE_CLOSING:
			# on continue de poll pour atteindre une fermeture propre
			break
		elif state == WebSocketPeer.STATE_CONNECTING:
			break
			
		if finished == 2:
			break
	
