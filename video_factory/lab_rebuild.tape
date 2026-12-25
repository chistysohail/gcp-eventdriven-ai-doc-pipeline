# VHS Tape: GCP Event-Driven Multimodal AI Pipeline - Recorded Student Lab Rebuild
Output video_factory/output/lab_rebuild_silent.mp4

Set Shell "bash"
Set FontFamily "DejaVu Sans Mono"
Set FontSize 18
Set Width 1920
Set Height 1080
Set Padding 24
Set Framerate 30
Set Theme "Catppuccin Mocha"
Set TypingSpeed 25ms

Hide
Type "source ~/venv/bin/activate && export PS1='$ ' && clear"
Enter
Sleep 500ms
Show

Type "# Lesson 01: GCP Event-Driven Multimodal AI Pipeline - Live Lab Rebuild"
Enter
Sleep 1s

Type "python3 video_factory/render_highlights.py terraform"
Enter
Sleep 4s

Ctrl+L
Type "python3 video_factory/render_highlights.py secrets"
Enter
Sleep 3.5s

Ctrl+L
Type "python3 video_factory/render_highlights.py drills"
Enter
Sleep 6s

Ctrl+L
Type "python3 video_factory/render_highlights.py tests"
Enter
Sleep 4s

Ctrl+L
Type "python3 video_factory/render_highlights.py teardown"
Enter
Sleep 5s
