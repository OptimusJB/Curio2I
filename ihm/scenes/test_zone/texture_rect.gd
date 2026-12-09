extends TextureRect
var thread = Thread.new()

func _ready() -> void:
	$"../".type_handler["camera_image"] = handle_image
	
func handle_image(requete):
	thread.start(create_image.bind(requete["data"]))
	
func create_image(image_bytes):
	var image = Image.new().load_jpg_from_buffer(image_bytes)
	var image_texture = ImageTexture.create_from_image(image)
	appliquer_image.call_deferred(image_texture)

func appliquer_image(image:ImageTexture):
	texture = image


func _on_timer_timeout() -> void:
	$"../".send($"../".create_requete({"type":"set_fps_max", "fps":Engine.get_frames_per_second()}, PackedByteArray()))
