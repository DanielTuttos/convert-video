import os
import uuid
import subprocess
import threading
import json
import time
import fcntl
from pathlib import Path
from queue import Queue
from flask import Flask, request, jsonify, send_file, send_from_directory

app = Flask(__name__)

UPLOAD_FOLDER  = '/tmp/videoconv/uploads'
OUTPUT_FOLDER  = '/tmp/videoconv/outputs'
JOBS_FILE      = '/tmp/videoconv/jobs.json'
MAX_FILES      = 10
JOB_TTL        = 3600

# Máximo de conversiones simultáneas (1 = secuencial, 2 = 2 en paralelo)
# En servidores con 1-2 vCPU lo óptimo es 1. Con 4+ vCPU puedes subir a 2.
MAX_CONCURRENT = max(1, (os.cpu_count() or 1) // 2)

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(OUTPUT_FOLDER, exist_ok=True)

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

QUALITY_MAP = {
    'low':    {'crf': '35', 'preset': 'ultrafast'},
    'medium': {'crf': '26', 'preset': 'superfast'},
    'high':   {'crf': '20', 'preset': 'veryfast'},
}

# ── Cola de conversión ──────────────────────────────────────────────────────

conversion_queue    = Queue()
active_conversions  = 0
queue_lock          = threading.Lock()

def queue_worker():
    """Worker que procesa jobs de la cola de uno en uno (o MAX_CONCURRENT)."""
    global active_conversions
    while True:
        job_args = conversion_queue.get()  # bloquea hasta que haya trabajo
        try:
            with queue_lock:
                active_conversions += 1
            _do_convert(*job_args)
        finally:
            with queue_lock:
                active_conversions -= 1
            conversion_queue.task_done()

# Lanzar workers según MAX_CONCURRENT
for _ in range(MAX_CONCURRENT):
    t = threading.Thread(target=queue_worker, daemon=True)
    t.start()

def enqueue_conversion(job_id, input_path, output_path, target_format, quality):
    """Pone el job en cola y actualiza su posición."""
    _update_job_safe(job_id, status='queued')
    conversion_queue.put((job_id, input_path, output_path, target_format, quality))
    # Calcular posición en cola
    pos = conversion_queue.qsize()
    _update_job_safe(job_id, queue_position=pos)

# ── Persistencia en disco ───────────────────────────────────────────────────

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
    tmp = JOBS_FILE + '.tmp.' + str(os.getpid()) + str(threading.get_ident())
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

# ── Limpieza automática ─────────────────────────────────────────────────────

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

# ── FFmpeg ──────────────────────────────────────────────────────────────────

def get_video_info(filepath):
    try:
        r = subprocess.run(
            ['ffprobe', '-v', 'quiet', '-print_format', 'json',
             '-show_format', '-show_streams', filepath],
            capture_output=True, text=True, timeout=30)
        data = json.loads(r.stdout)
        duration = float(data.get('format', {}).get('duration', 0))
        streams = data.get('streams', [])
        video_codec = next(
            (s.get('codec_name') for s in streams if s.get('codec_type') == 'video'), None)
        audio_codec = next(
            (s.get('codec_name') for s in streams if s.get('codec_type') == 'audio'), None)
        return duration, video_codec, audio_codec
    except Exception:
        return 0, None, None

def can_remux(src_video, src_audio, target_format):
    compat = {
        'mp4':  {'video': ('h264','hevc','h265'), 'audio': ('aac','mp3')},
        'mkv':  {'video': ('h264','hevc','h265','vp8','vp9','av1'), 'audio': ('aac','mp3','opus','vorbis','flac')},
        'mov':  {'video': ('h264','hevc','h265'), 'audio': ('aac',)},
        'webm': {'video': ('vp8','vp9','av1'),    'audio': ('opus','vorbis')},
    }
    c = compat.get(target_format)
    if not c: return False
    return (src_video and src_video.lower() in c['video'] and
            src_audio and src_audio.lower() in c['audio'])

def build_ffmpeg_cmd(input_path, output_path, target_format, quality,
                     src_video_codec, src_audio_codec):
    fmt = SUPPORTED_FORMATS[target_format]
    q   = QUALITY_MAP.get(quality, QUALITY_MAP['medium'])
    audio_only = target_format in ('mp3', 'aac', 'wav', 'ogg')

    cmd = ['ffmpeg', '-threads', str(CPU_CORES), '-i', input_path, '-y']

    if target_format == 'gif':
        cmd += ['-vf', 'fps=10,scale=320:-1:flags=bilinear', '-loop', '0']
        return cmd + [output_path], 'recodificar'

    if audio_only:
        cmd += ['-vn']
        if target_format == 'mp3':
            cmd += ['-acodec', 'libmp3lame', '-q:a', '4']
        elif target_format == 'aac':
            cmd += ['-acodec', 'aac', '-b:a', '192k']
        elif target_format == 'wav':
            cmd += ['-acodec', 'pcm_s16le']
        elif target_format == 'ogg':
            cmd += ['-acodec', 'libvorbis', '-q:a', '4']
        return cmd + [output_path], 'audio'

    if can_remux(src_video_codec, src_audio_codec, target_format):
        return cmd + ['-vcodec', 'copy', '-acodec', 'copy', output_path], 'remux'

    video_copy_compat = {
        'mp4': ('h264','hevc','h265'),
        'mkv': ('h264','hevc','h265','vp8','vp9','av1'),
        'mov': ('h264','hevc','h265'),
    }
    if src_video_codec and src_video_codec.lower() in video_copy_compat.get(target_format, ()):
        cmd += ['-vcodec', 'copy']
        cmd += (['-acodec', fmt['audio'], '-b:a', '192k'] if fmt['audio'] else ['-an'])
        return cmd + [output_path], 'copy-video'

    if fmt['codec']:
        cmd += ['-vcodec', fmt['codec']]
        if fmt['codec'] == 'libx264':
            cmd += ['-preset', q['preset'], '-crf', q['crf'],
                    '-tune', 'fastdecode', '-movflags', '+faststart',
                    '-threads', str(CPU_CORES)]
        elif fmt['codec'] == 'libvpx-vp9':
            cmd += ['-crf', q['crf'], '-b:v', '0',
                    '-cpu-used', '5', '-row-mt', '1',
                    '-threads', str(CPU_CORES)]
        elif fmt['codec'] == 'mpeg4':
            cmd += ['-q:v', '6']
        elif fmt['codec'] in ('flv', 'wmv2', 'mpeg2video'):
            cmd += ['-b:v', '1500k']

    if fmt['audio']:
        cmd += ['-acodec', fmt['audio']]
        if fmt['audio'] == 'aac':        cmd += ['-b:a', '192k']
        elif fmt['audio'] == 'libmp3lame': cmd += ['-q:a', '4']
        elif fmt['audio'] == 'libopus':  cmd += ['-b:a', '128k']
    else:
        cmd += ['-an']

    return cmd + [output_path], 'recodificar'


def _do_convert(job_id, input_path, output_path, target_format, quality):
    """Ejecuta la conversión real. Llamado por el worker de la cola."""
    _update_job_safe(job_id, status='converting', progress=0, queue_position=0)

    fmt = SUPPORTED_FORMATS.get(target_format)
    if not fmt:
        _update_job_safe(job_id, status='error', error=f'Formato no soportado: {target_format}')
        return

    duration, src_video, src_audio = get_video_info(input_path)
    cmd, mode = build_ffmpeg_cmd(input_path, output_path, target_format, quality,
                                  src_video, src_audio)
    _update_job_safe(job_id, conversion_mode=mode)

    try:
        proc = subprocess.Popen(cmd, stderr=subprocess.PIPE,
                                stdout=subprocess.DEVNULL, text=True)
        _update_job_safe(job_id, pid=proc.pid)

        for line in proc.stderr:
            if duration > 0 and 'time=' in line:
                try:
                    ts = line.split('time=')[1].split(' ')[0].strip()
                    if ts and ts != 'N/A':
                        h, m, s = ts.split(':')
                        secs = float(h)*3600 + float(m)*60 + float(s)
                        _update_job_safe(job_id, progress=min(99, int(secs/duration*100)))
                except Exception:
                    pass

        proc.wait()

        if proc.returncode == 0:
            _update_job_safe(job_id, status='done', progress=100,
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


# ── Rutas ───────────────────────────────────────────────────────────────────

@app.route('/')
def index():
    return send_from_directory('.', 'index.html')

@app.route('/api/formats')
def get_formats():
    return jsonify(list(SUPPORTED_FORMATS.keys()))

@app.route('/api/queue-status')
def queue_status():
    return jsonify({
        'queued':     conversion_queue.qsize(),
        'active':     active_conversions,
        'max_concurrent': MAX_CONCURRENT,
    })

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
        # Nombre limpio: solo nombre original + nuevo formato, sin UUID
        clean_stem  = Path(f.filename).stem
        # Quitar posibles UUIDs pegados al inicio (ej: "abc123_video.mp4" → "video.mp4")
        import re
        clean_stem  = re.sub(r'^[a-f0-9-]{8,}_', '', clean_stem).strip()
        # Si el nombre entero era un UUID puro, también limpiarlo
        clean_stem  = re.sub(r'^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$', 'video', clean_stem)
        if not clean_stem:
            clean_stem = 'video'
        output_name = clean_stem + '.' + SUPPORTED_FORMATS[target_format]['ext']
        # El archivo interno sigue usando UUID para evitar colisiones en disco
        output_path = os.path.join(OUTPUT_FOLDER, f'{job_id}_{output_name}')

        set_job(job_id, {
            'id':            job_id,
            'original_name': f.filename,
            'output_name':   output_name,
            'status':        'uploading',
            'progress':      0,
            'queue_position': 0,
            'target_format': target_format,
            'created_at':    time.time(),
        })

        f.save(input_path)
        enqueue_conversion(job_id, input_path, output_path, target_format, quality)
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
