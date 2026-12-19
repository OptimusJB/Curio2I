extends TextureRect
var thread = Thread.new()
const NULL = -1

var debut_traitement = -1
var duree_traitement = -1

func _ready() -> void:
	$"../".type_handler["camera_image"] = handle_image
	
func handle_image(requete):
	$Label.fps_reception += 1
	if thread.is_started():
		return
	debut_traitement = Time.get_ticks_usec()*1e6
	thread.start(create_image.bind(requete["data"]))
	
func create_image(image_bytes):
	var image = Image.new()
	var err = image.load_jpg_from_buffer(image_bytes)
	var image_texture = ImageTexture.create_from_image(image)
	appliquer_image.call_deferred(image_texture)

func appliquer_image(image:ImageTexture):
	texture = image
	$Label.fps_affichage += 1
	thread.wait_to_finish()
	var temps_dernier_traitement = Time.get_ticks_usec()*1e6
	duree_traitement = duree_traitement * 0.9 + temps_dernier_traitement * 0.1


func _on_timer_timeout() -> void:
	if not $"../".est_connecte():
		return
	
	if duree_traitement == NULL:
		return
		
	var commande = {"type":"set_fps_max", "fps":round(1.0/duree_traitement)}
	$"../".add_module_for(commande, "camera")
	var requete = $"../".create_requete(commande, PackedByteArray())
	
	$"../".send(requete)

func _process(delta: float) -> void:
	#print("fps : %d" % Engine.get_frames_per_second())
	pass
