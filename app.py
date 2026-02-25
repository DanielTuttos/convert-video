import os
import uuid
import subprocess
import threading
import json
import time
import fcntl
from pathlib import Path
from flask import Flask, request, jsonify, send_file, send_from_directory

app = Flask(__name__)

UPLOAD_FOLDER = '/tmp/videoconv/uploads'
OUTPUT_FOLDER = '/tmp/videoconv/outputs'
JOBS_FILE     = '/tmp/videoconv/jobs.json'
MAX_FILES     = 10
JOB_TTL       = 3600

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(OUTPUT_FOLDER, exist_ok=True)

# Detectar núcleos disponibles para dárselos todos a FFmpeg
CPU_CORES = os.cpu_count() or 1

SUPPORTED_FORMATS = {
    'mp4':  {'codec': 'libx264',    'audio': 'aac',        'ext': 'mp4'},
    'webm': {'codec': 'libvpx-vp9', 'audio': 'libopus',    'ext': 'webm'},
    'avi':  {'codec': 'mpeg4',      'audio': 'mp3',         'ext': 'avi'},
    'mov':  {'codec': 'libx264',    'audio': 'aac',         'ext': 'mov'},
    'mkv':  {'codec': 'libx264',    'audio': 'aac',         'ext': 'mkv'},
    'flv':  {'codec': 'flv',        'audio': 'mp3',         'ext': 'flv'},
    'wmv':  {'codec': 'wmv2',       'audio': 'wmav2',       'ext': 'wmv'},
    'mpeg': {'codec': 'mpeg2video', 'audio': 'mp2',         'ext': 'mpeg'},
    'gif':  {'codec': 'gif',        'audio': None,          'ext': 'gif'},
    'mp3':  {'codec': None,         'audio': 'libmp3lame',  'ext': 'mp3'},
    'aac':  {'codec': None,         'audio': 'aac',         'ext': 'aac'},
    'wav':  {'codec': None,         'audio': 'pcm_s16le',   'ext': 'wav'},
    'ogg':  {'codec': None,         'audio': 'libvorbis',   'ext': 'ogg'},
}

# Presets optimizados para velocidad máxima manteniendo calidad aceptable
# ultrafast = ~5x más rápido que medium, archivo ~20% más grande (vale la pena)
QUALITY_MAP = {
    'low':    {'crf': '35', 'preset': 'ultrafast'},
    'medium': {'crf': '26', 'preset': 'superfast'},  # superfast en vez de medium
    'high':   {'crf': '20', 'preset': 'veryfast'},   # veryfast en vez de slow
}

# ── Persistencia en disco ──

def _load_jobs():
    try:
        with open(JOBS_FILE, 'r') as f:
            fcntl.flock(f, fcntl.LOCK_SH)
            try:
                return json.load(f)
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)
    except Exception:
        return {}

def _save_jobs(data):
    tmp = JOBS_FILE + '.tmp.' + str(os.getpid())
    with open(tmp, 'w') as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            json.dump(data, f)
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)
    os.replace(tmp, JOBS_FILE)

def _update_job_safe(job_id, **kwargs):
    lock_path = JOBS_FILE + '.lock'
    with open(lock_path, 'w') as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            jobs = _load_jobs()
            if job_id in jobs:
                jobs[job_id].update(kwargs)
                _save_jobs(jobs)
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)

def get_job(job_id):
    return _load_jobs().get(job_id)

def set_job(job_id, data):
    lock_path = JOBS_FILE + '.lock'
    with open(lock_path, 'w') as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            jobs = _load_jobs()
            jobs[job_id] = data
            _save_jobs(jobs)
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)

def delete_job(job_id):
    lock_path = JOBS_FILE + '.lock'
    with open(lock_path, 'w') as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            jobs = _load_jobs()
            jobs.pop(job_id, None)
            _save_jobs(jobs)
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)

# ── Limpieza automática ──

def cleanup_loop():
    while True:
        time.sleep(300)
        now = time.time()
        lock_path = JOBS_FILE + '.lock'
        try:
            with open(lock_path, 'w') as lf:
                fcntl.flock(lf, fcntl.LOCK_EX)
                try:
                    jobs = _load_jobs()
                    to_del = [
                        jid for jid, j in jobs.items()
                        if now - j.get('created_at', now) > JOB_TTL
                    ]
                    for jid in to_del:
                        path = jobs[jid].get('output_path', '')
                        if path and os.path.exists(path):
                            try: os.remove(path)
                            except: pass
                        jobs.pop(jid)
                    if to_del:
                        _save_jobs(jobs)
                finally:
                    fcntl.flock(lf, fcntl.LOCK_UN)
        except Exception:
            pass

threading.Thread(target=cleanup_loop, daemon=True).start()

# ── Conversión ──

def get_video_info(filepath):
    """Obtiene duración Y si el video necesita recodificación o solo remux."""
    try:
        r = subprocess.run(
            ['ffprobe', '-v', 'quiet', '-print_format', 'json',
             '-show_format', '-show_streams', filepath],
            capture_output=True, text=True, timeout=30)
        data = json.loads(r.stdout)
        duration = float(data.get('format', {}).get('duration', 0))
        streams = data.get('streams', [])
        video_codec = next(
            (s.get('codec_name') for s in streams if s.get('codec_type') == 'video'),
            None)
        audio_codec = next(
            (s.get('codec_name') for s in streams if s.get('codec_type') == 'audio'),
            None)
        return duration, video_codec, audio_codec
    except Exception:
        return 0, None, None

def can_remux(src_video_codec, src_audio_codec, target_format):
    """
    Si el codec de origen ya es compatible con el contenedor destino,
    hacemos remux (copiar streams sin recodificar) → instantáneo.
    """
    remux_map = {
        'mp4':  {'video': ('h264', 'hevc', 'h265'), 'audio': ('aac', 'mp3')},
        'mkv':  {'video': ('h264', 'hevc', 'h265', 'vp8', 'vp9', 'av1'), 'audio': ('aac', 'mp3', 'opus', 'vorbis', 'flac')},
        'mov':  {'video': ('h264', 'hevc', 'h265'), 'audio': ('aac',)},
        'webm': {'video': ('vp8', 'vp9', 'av1'), 'audio': ('opus', 'vorbis')},
    }
    compat = remux_map.get(target_format)
    if not compat:
        return False
    video_ok = src_video_codec and src_video_codec.lower() in compat['video']
    audio_ok = src_audio_codec and src_audio_codec.lower() in compat['audio']
    return video_ok and audio_ok

def build_ffmpeg_cmd(input_path, output_path, target_format, quality,
                     src_video_codec, src_audio_codec):
    """
    Construye el comando FFmpeg más rápido posible para la conversión pedida.
    Estrategia de velocidad (de más rápido a más lento):
      1. Remux (copy) — si los codecs ya son compatibles → casi instantáneo
      2. Copy video + recodificar solo audio — si solo el audio es incompatible
      3. Recodificar todo con preset ultrafast/superfast
    """
    fmt = SUPPORTED_FORMATS[target_format]
    q   = QUALITY_MAP.get(quality, QUALITY_MAP['medium'])
    audio_only = target_format in ('mp3', 'aac', 'wav', 'ogg')

    # Base: entrada + sobrescribir + usar todos los threads disponibles
    cmd = [
        'ffmpeg',
        '-threads', str(CPU_CORES),   # usar todos los núcleos
        '-i', input_path,
        '-y',
    ]

    # ── Caso especial: GIF ──
    if target_format == 'gif':
        cmd += [
            '-vf', 'fps=10,scale=320:-1:flags=bilinear',  # bilinear >> lanczos en velocidad
            '-loop', '0',
        ]
        cmd.append(output_path)
        return cmd, 'recodificar'

    # ── Solo audio ──
    if audio_only:
        cmd += ['-vn']
        if fmt['audio']:
            if target_format == 'mp3':
                # -q:a 4 = calidad VBR rápida (~165kbps), más rápido que CBR fijo
                cmd += ['-acodec', 'libmp3lame', '-q:a', '4']
            elif target_format == 'aac':
                cmd += ['-acodec', 'aac', '-b:a', '192k']
            elif target_format == 'wav':
                cmd += ['-acodec', 'pcm_s16le']  # sin pérdida, instantáneo
            elif target_format == 'ogg':
                cmd += ['-acodec', 'libvorbis', '-q:a', '4']
        cmd.append(output_path)
        return cmd, 'audio'

    # ── Video: intentar remux primero ──
    if can_remux(src_video_codec, src_audio_codec, target_format):
        cmd += ['-vcodec', 'copy', '-acodec', 'copy']
        cmd.append(output_path)
        return cmd, 'remux'

    # ── Video: intentar copiar solo el stream de video ──
    video_copy_formats = {
        'mp4': ('h264', 'hevc', 'h265'),
        'mkv': ('h264', 'hevc', 'h265', 'vp8', 'vp9', 'av1'),
        'mov': ('h264', 'hevc', 'h265'),
    }
    video_compat = video_copy_formats.get(target_format, ())
    if src_video_codec and src_video_codec.lower() in video_compat:
        cmd += ['-vcodec', 'copy']
        if fmt['audio']:
            cmd += ['-acodec', fmt['audio'], '-b:a', '192k']
        else:
            cmd += ['-an']
        cmd.append(output_path)
        return cmd, 'copy-video'

    # ── Video: recodificación completa optimizada ──
    if fmt['codec']:
        cmd += ['-vcodec', fmt['codec']]

        if fmt['codec'] == 'libx264':
            cmd += [
                '-preset', q['preset'],
                '-crf', q['crf'],
                '-tune', 'fastdecode',       # optimiza para decodificación rápida
                '-movflags', '+faststart',   # mueve metadatos al inicio (streaming)
                '-threads', str(CPU_CORES),
            ]

        elif fmt['codec'] == 'libvpx-vp9':
            cmd += [
                '-crf', q['crf'],
                '-b:v', '0',
                '-cpu-used', '5',            # 0=calidad máx, 8=velocidad máx; 5 es buen balance
                '-row-mt', '1',              # multi-threading por filas → usa todos los cores
                '-threads', str(CPU_CORES),
            ]

        elif fmt['codec'] == 'mpeg4':
            cmd += ['-q:v', '6']             # calidad variable rápida para AVI

        elif fmt['codec'] in ('flv', 'wmv2', 'mpeg2video'):
            cmd += ['-b:v', '1500k']         # bitrate fijo, más predecible en velocidad

    # Audio en recodificación completa
    if fmt['audio']:
        cmd += ['-acodec', fmt['audio']]
        if fmt['audio'] == 'aac':
            cmd += ['-b:a', '192k']
        elif fmt['audio'] == 'libmp3lame':
            cmd += ['-q:a', '4']
        elif fmt['audio'] == 'libopus':
            cmd += ['-b:a', '128k']
    else:
        cmd += ['-an']

    cmd.append(output_path)
    return cmd, 'recodificar'


def convert_video(job_id, input_path, output_path, target_format, quality):
    _update_job_safe(job_id, status='converting', progress=0)

    fmt = SUPPORTED_FORMATS.get(target_format)
    if not fmt:
        _update_job_safe(job_id, status='error', error=f'Formato no soportado: {target_format}')
        return

    duration, src_video_codec, src_audio_codec = get_video_info(input_path)

    cmd, mode = build_ffmpeg_cmd(
        input_path, output_path, target_format, quality,
        src_video_codec, src_audio_codec
    )

    # Loguear el modo para depuración
    _update_job_safe(job_id, conversion_mode=mode)

    try:
        proc = subprocess.Popen(
            cmd,
            stderr=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            text=True
        )
        _update_job_safe(job_id, pid=proc.pid)

        for line in proc.stderr:
            if duration > 0 and 'time=' in line:
                try:
                    ts = line.split('time=')[1].split(' ')[0].strip()
                    if ts and ts != 'N/A':
                        h, m, s = ts.split(':')
                        secs = float(h)*3600 + float(m)*60 + float(s)
                        prog = min(99, int(secs / duration * 100))
                        _update_job_safe(job_id, progress=prog)
                except Exception:
                    pass

        proc.wait()

        if proc.returncode == 0:
            _update_job_safe(job_id,
                status='done',
                progress=100,
                output_path=output_path,
                output_name=os.path.basename(output_path))
        else:
            _update_job_safe(job_id, status='error', error='FFmpeg terminó con error')

    except Exception as e:
        _update_job_safe(job_id, status='error', error=str(e))
    finally:
        if os.path.exists(input_path):
            try: os.remove(input_path)
            except: pass


# ── Rutas ──

@app.route('/')
def index():
    return send_from_directory('.', 'index.html')

@app.route('/api/formats')
def get_formats():
    return jsonify(list(SUPPORTED_FORMATS.keys()))

@app.route('/api/upload', methods=['POST'])
def upload():
    files = request.files.getlist('videos')
    if not files:
        return jsonify({'error': 'No se enviaron archivos'}), 400
    if len(files) > MAX_FILES:
        return jsonify({'error': f'Máximo {MAX_FILES} archivos'}), 400

    target_format = request.form.get('format', 'mp4')
    quality       = request.form.get('quality', 'medium')

    if target_format not in SUPPORTED_FORMATS:
        return jsonify({'error': f'Formato no soportado: {target_format}'}), 400

    job_ids = []
    for f in files:
        if not f.filename:
            continue

        job_id      = str(uuid.uuid4())
        ext         = Path(f.filename).suffix or '.bin'
        input_path  = os.path.join(UPLOAD_FOLDER, f'{job_id}{ext}')
        output_name = Path(f.filename).stem + '.' + SUPPORTED_FORMATS[target_format]['ext']
        output_path = os.path.join(OUTPUT_FOLDER, f'{job_id}_{output_name}')

        set_job(job_id, {
            'id':            job_id,
            'original_name': f.filename,
            'output_name':   output_name,
            'status':        'uploading',
            'progress':      0,
            'target_format': target_format,
            'created_at':    time.time(),
        })

        f.save(input_path)
        _update_job_safe(job_id, status='queued')

        threading.Thread(
            target=convert_video,
            args=(job_id, input_path, output_path, target_format, quality),
            daemon=True
        ).start()
        job_ids.append(job_id)

    return jsonify({'job_ids': job_ids})

@app.route('/api/status/<job_id>')
def status(job_id):
    job = get_job(job_id)
    if not job:
        return jsonify({'error': 'Job no encontrado'}), 404
    elapsed = time.time() - job.get('created_at', time.time())
    job['expires_in'] = max(0, int(JOB_TTL - elapsed))
    return jsonify(job)

@app.route('/api/download/<job_id>')
def download(job_id):
    job = get_job(job_id)
    if not job or job.get('status') != 'done':
        return jsonify({'error': 'No disponible'}), 404
    path = job.get('output_path', '')
    if not os.path.exists(path):
        return jsonify({'error': 'Archivo expirado o eliminado'}), 410
    return send_file(path, as_attachment=True, download_name=job['output_name'])

@app.route('/api/cancel/<job_id>', methods=['POST'])
def cancel(job_id):
    job = get_job(job_id)
    if job:
        pid = job.get('pid')
        if pid:
            try: os.kill(pid, 9)
            except: pass
        _update_job_safe(job_id, status='cancelled')
    return jsonify({'ok': True})

@app.route('/api/delete/<job_id>', methods=['POST'])
def delete(job_id):
    job = get_job(job_id)
    if job:
        path = job.get('output_path', '')
        if path and os.path.exists(path):
            try: os.remove(path)
            except: pass
        delete_job(job_id)
    return jsonify({'ok': True})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=7860, debug=False)
