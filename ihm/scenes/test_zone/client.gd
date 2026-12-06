extends Node

# macros
const PING_INTERVAL = 5
const TIMEOUT_TIME = 20

# variables
var socket = WebSocketPeer.new()
var thread = Thread.new()
var mutex = Mutex.new()

var main_data = []
var socket_data = []

var last_ping_received = 0
var last_ping_sent = 0

var type_handler = {"ping":ping}

func ping(data):
	print("ping reçu")
	pass
	
func _ready():
	se_connecter()
	

func se_connecter():
	if socket.get_ready_state() != socket.STATE_CLOSED or thread.is_alive():
		push_error("socket déjà en mode connecté")
		return
	thread.start(try_connect)

func try_connect():
	socket.connect_to_url("ws://localhost:25565")
	last_ping_received = Time.get_ticks_msec()
	boucle()
	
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
			
func boucle():
	while true:
		socket.poll()
		check_timeout()
		var state = socket.get_ready_state()
		if state == WebSocketPeer.STATE_OPEN:
			#while socket.get_available_packet_count():
			if socket.get_available_packet_count():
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
						continue
						#break
					
					# on fait quelques vérifications de conformité
					if "type" not in data.keys():
						push_error("la clé 'type' est absente. Message : %s" % paquet)
						socket.close()
						continue
						#break
						
					if data["type"] not in type_handler.keys():
						push_error("le type demandé n'est pas présent dans type_handler. Message : %s" % paquet)
						socket.close()
						continue
						#break
					
					# on appelle la fonction correspondante
					type_handler[data["type"]].call(data)
				else:
					# c'est des bytes
					pass
				
		elif state == WebSocketPeer.STATE_CLOSED:
			var code = socket.get_close_code()
			var reason = socket.get_close_reason()
			print("WebSocket fermé, code : %d, raison : %s. Propre: %s" % [code, reason, code != -1])
			return
			
		elif state == WebSocketPeer.STATE_CLOSING:
			# on continue de poll pour atteindre une fermeture propre
			pass
		elif state == WebSocketPeer.STATE_CONNECTING:
			pass
		
		
		OS.delay_msec(100) # 0.1 seconde
	
