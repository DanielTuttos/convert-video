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
JOB_TTL       = 3600  # 1 hora

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(OUTPUT_FOLDER, exist_ok=True)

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

# ── Persistencia en disco (safe para múltiples threads) ──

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
    """Lee, modifica y guarda con lock exclusivo para evitar race conditions."""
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

# ── Limpieza automática cada 5 min ──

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

def get_video_duration(filepath):
    try:
        r = subprocess.run(
            ['ffprobe', '-v', 'quiet', '-print_format', 'json', '-show_format', filepath],
            capture_output=True, text=True, timeout=30)
        return float(json.loads(r.stdout).get('format', {}).get('duration', 0))
    except Exception:
        return 0

def convert_video(job_id, input_path, output_path, target_format, quality):
    _update_job_safe(job_id, status='converting', progress=0)

    fmt = SUPPORTED_FORMATS.get(target_format)
    if not fmt:
        _update_job_safe(job_id, status='error', error=f'Formato no soportado: {target_format}')
        return

    duration = get_video_duration(input_path)

    qmap = {
        'low':    ('35', 'ultrafast'),
        'medium': ('23', 'medium'),
        'high':   ('18', 'slow'),
    }
    crf, preset = qmap.get(quality, qmap['medium'])

    cmd = ['ffmpeg', '-i', input_path, '-y']
    audio_only = target_format in ('mp3', 'aac', 'wav', 'ogg')

    if target_format == 'gif':
        cmd += ['-vf', 'fps=10,scale=320:-1:flags=lanczos', '-loop', '0']
    elif audio_only:
        cmd += ['-vn']
        if fmt['audio']:
            cmd += ['-acodec', fmt['audio']]
    else:
        if fmt['codec']:
            cmd += ['-vcodec', fmt['codec']]
            if fmt['codec'] in ('libx264', 'libvpx-vp9'):
                cmd += ['-crf', crf]
            if fmt['codec'] == 'libx264':
                cmd += ['-preset', preset]
        cmd += (['-acodec', fmt['audio']] if fmt['audio'] else ['-an'])

    cmd.append(output_path)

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

        t = threading.Thread(
            target=convert_video,
            args=(job_id, input_path, output_path, target_format, quality),
            daemon=True
        )
        t.start()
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
