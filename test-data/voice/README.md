# Synthetic video-note fixture

`short-video-note.mp4` is generated black 32x32 video, H.264, 10 fps for 1 s,
with a synthetic 440 Hz AAC audio track at 16 kHz. No personal content or
external media. SHA256 `10f7f6dc98519821d48dbbb211aa90953b668f72236076ee1bcd864bd6789219`.

Generation (FFmpeg local; no runtime dependency on FFmpeg):

```sh
ffmpeg -hide_banner -loglevel error -nostdin \
  -f lavfi -i 'color=c=black:s=32x32:r=10:d=1' \
  -f lavfi -i 'sine=frequency=440:sample_rate=16000:duration=1' \
  -c:v libx264 -pix_fmt yuv420p -c:a aac -b:a 24k \
  -map_metadata -1 -movflags +faststart -threads 1 -t 1 short-video-note.mp4
```

The local mock checks original MP4 bytes and MIME/filename in the actual
Groq multipart request. The synthetic returned transcript is not evidence
of external provider transcription quality.
