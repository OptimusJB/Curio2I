extends Label

var fps_reception = 0
var fps_affichage = 0



func _on_timer_timeout() -> void:
	text = "FPS réception : %d \nFPS affichage : %d" % [fps_reception, fps_affichage]
	fps_reception = 0
	fps_affichage = 0
