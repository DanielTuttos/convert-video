import os, uuid, subprocess, threading, json, time, re, sqlite3
from pathlib import Path
from queue import Queue
from contextlib import contextmanager
from flask import Flask, request, jsonify, send_file, send_from_directory

app = Flask(__name__)

UPLOAD_FOLDER = '/tmp/videoconv/uploads'
OUTPUT_FOLDER = '/tmp/videoconv/outputs'
DB_PATH       = '/tmp/videoconv/jobs.db'
MAX_FILES     = 10
JOB_TTL       = 3600
CPU_CORES     = os.cpu_count() or 1
MAX_CONCURRENT = 1  # 1 a la vez: más rápido que N compitiendo por CPU

os.makedirs(UPLOAD_FOLDER, exist_ok=True)
os.makedirs(OUTPUT_FOLDER, exist_ok=True)

# ── SQLite: mucho más robusto que JSON + fcntl ──────────────────────────────

def init_db():
    with sqlite3.connect(DB_PATH) as con:
        con.execute('''CREATE TABLE IF NOT EXISTS jobs (
            id           TEXT PRIMARY KEY,
            data         TEXT NOT NULL,
            created_at   REAL NOT NULL
        )''')
        con.commit()

init_db()

@contextmanager
def get_db():
    con = sqlite3.connect(DB_PATH, timeout=10, check_same_thread=False)
    con.row_factory = sqlite3.Row
    try:
        yield con
        con.commit()
    finally:
        con.close()

def db_get(job_id):
    with get_db() as con:
        row = con.execute('SELECT data FROM jobs WHERE id=?', (job_id,)).fetchone()
    return json.loads(row['data']) if row else None

def db_set(job_id, data):
    with get_db() as con:
        con.execute('INSERT OR REPLACE INTO jobs (id, data, created_at) VALUES (?,?,?)',
                    (job_id, json.dumps(data, ensure_ascii=False), data.get('created_at', time.time())))

def db_update(job_id, **kwargs):
    with get_db() as con:
        row = con.execute('SELECT data FROM jobs WHERE id=?', (job_id,)).fetchone()
        if row:
            data = json.loads(row['data'])
            data.update(kwargs)
            con.execute('UPDATE jobs SET data=? WHERE id=?',
                        (json.dumps(data, ensure_ascii=False), job_id))

def db_delete(job_id):
    with get_db() as con:
        con.execute('DELETE FROM jobs WHERE id=?', (job_id,))

def db_cleanup():
    cutoff = time.time() - JOB_TTL
    with get_db() as con:
        rows = con.execute('SELECT data FROM jobs WHERE created_at<?', (cutoff,)).fetchall()
        for row in rows:
            d = json.loads(row['data'])
            p = d.get('output_path','')
            if p and os.path.exists(p):
                try: os.remove(p)
                except: pass
        con.execute('DELETE FROM jobs WHERE created_at<?', (cutoff,))

# ── Cola de conversión ──────────────────────────────────────────────────────

conversion_queue = Queue()

def queue_worker():
    while True:
        args = conversion_queue.get()
        try:
            _do_convert(*args)
        except Exception as e:
            try: db_update(args[0], status='error', error=str(e))
            except: pass
        finally:
            conversion_queue.task_done()

for _ in range(MAX_CONCURRENT):
    threading.Thread(target=queue_worker, daemon=True).start()

def cleanup_loop():
    while True:
        time.sleep(300)
        try: db_cleanup()
        except: pass

threading.Thread(target=cleanup_loop, daemon=True).start()

# ── Formatos ────────────────────────────────────────────────────────────────

SUPPORTED_FORMATS = {
    'mp4':  {'codec': 'libx264',    'audio': 'aac',       'ext': 'mp4'},
    'webm': {'codec': 'libvpx-vp9', 'audio': 'libopus',   'ext': 'webm'},
    'avi':  {'codec': 'mpeg4',      'audio': 'mp3',        'ext': 'avi'},
    'mov':  {'codec': 'libx264',    'audio': 'aac',        'ext': 'mov'},
    'mkv':  {'codec': 'libx264',    'audio': 'aac',        'ext': 'mkv'},
    'flv':  {'codec': 'flv',        'audio': 'mp3',        'ext': 'flv'},
    'wmv':  {'codec': 'wmv2',       'audio': 'wmav2',      'ext': 'wmv'},
    'mpeg': {'codec': 'mpeg2video', 'audio': 'mp2',        'ext': 'mpeg'},
    'gif':  {'codec': 'gif',        'audio': None,         'ext': 'gif'},
    'mp3':  {'codec': None,         'audio': 'libmp3lame', 'ext': 'mp3'},
    'aac':  {'codec': None,         'audio': 'aac',        'ext': 'aac'},
    'wav':  {'codec': None,         'audio': 'pcm_s16le',  'ext': 'wav'},
    'ogg':  {'codec': None,         'audio': 'libvorbis',  'ext': 'ogg'},
}

QUALITY_MAP = {
    'low':    {'crf': '35', 'preset': 'ultrafast'},
    'medium': {'crf': '26', 'preset': 'superfast'},
    'high':   {'crf': '20', 'preset': 'veryfast'},
}

# ── FFmpeg ───────────────────────────────────────────────────────────────────

def get_video_info(filepath):
    try:
        r = subprocess.run(
            ['ffprobe', '-v', 'quiet', '-print_format', 'json',
             '-show_format', '-show_streams', filepath],
            capture_output=True, text=True, timeout=30)
        data = json.loads(r.stdout)
        duration = float(data.get('format', {}).get('duration', 0))
        streams  = data.get('streams', [])
        src_v = next((s.get('codec_name') for s in streams if s.get('codec_type')=='video'), None)
        src_a = next((s.get('codec_name') for s in streams if s.get('codec_type')=='audio'), None)
        return duration, src_v, src_a
    except:
        return 0, None, None

REMUX_COMPAT = {
    'mp4':  {'v': ('h264','hevc','h265'),                          'a': ('aac','mp3')},
    'mkv':  {'v': ('h264','hevc','h265','vp8','vp9','av1'),        'a': ('aac','mp3','opus','vorbis','flac')},
    'mov':  {'v': ('h264','hevc','h265'),                          'a': ('aac',)},
    'webm': {'v': ('vp8','vp9','av1'),                             'a': ('opus','vorbis')},
}

def build_cmd(input_path, output_path, target_format, quality, src_v, src_a):
    fmt   = SUPPORTED_FORMATS[target_format]
    q     = QUALITY_MAP.get(quality, QUALITY_MAP['medium'])
    base  = ['ffmpeg', '-threads', str(CPU_CORES), '-i', input_path, '-y']
    audio_only = target_format in ('mp3','aac','wav','ogg')

    if target_format == 'gif':
        return base + ['-vf','fps=10,scale=320:-1:flags=bilinear','-loop','0', output_path], 'gif'

    if audio_only:
        audio_args = {
            'mp3': ['-acodec','libmp3lame','-q:a','4'],
            'aac': ['-acodec','aac','-b:a','192k'],
            'wav': ['-acodec','pcm_s16le'],
            'ogg': ['-acodec','libvorbis','-q:a','4'],
        }
        return base + ['-vn'] + audio_args[target_format] + [output_path], 'audio'

    # Remux completo (instantáneo)
    c = REMUX_COMPAT.get(target_format, {})
    if (src_v and src_v.lower() in c.get('v',()) and
        src_a and src_a.lower() in c.get('a',())):
        return base + ['-vcodec','copy','-acodec','copy', output_path], 'remux'

    # Copiar solo video
    v_copy = {'mp4':('h264','hevc','h265'),'mkv':('h264','hevc','h265','vp8','vp9','av1'),'mov':('h264','hevc','h265')}
    if src_v and src_v.lower() in v_copy.get(target_format,()):
        a_part = ['-acodec', fmt['audio'], '-b:a','192k'] if fmt['audio'] else ['-an']
        return base + ['-vcodec','copy'] + a_part + [output_path], 'copy-video'

    # Recodificación completa
    cmd = base[:]
    if fmt['codec']:
        cmd += ['-vcodec', fmt['codec']]
        if fmt['codec'] == 'libx264':
            cmd += ['-preset',q['preset'],'-crf',q['crf'],'-tune','fastdecode',
                    '-movflags','+faststart','-threads',str(CPU_CORES)]
        elif fmt['codec'] == 'libvpx-vp9':
            cmd += ['-crf',q['crf'],'-b:v','0','-cpu-used','5','-row-mt','1',
                    '-threads',str(CPU_CORES)]
        elif fmt['codec'] == 'mpeg4':
            cmd += ['-q:v','6']
        else:
            cmd += ['-b:v','1500k']

    if fmt['audio']:
        cmd += ['-acodec',fmt['audio']]
        if fmt['audio']=='aac':         cmd += ['-b:a','192k']
        elif fmt['audio']=='libmp3lame':cmd += ['-q:a','4']
        elif fmt['audio']=='libopus':   cmd += ['-b:a','128k']
    else:
        cmd += ['-an']

    return cmd + [output_path], 'recodificar'


def _do_convert(job_id, input_path, output_path, target_format, quality):
    db_update(job_id, status='converting', progress=0, queue_position=0)

    duration, src_v, src_a = get_video_info(input_path)
    cmd, mode = build_cmd(input_path, output_path, target_format, quality, src_v, src_a)
    db_update(job_id, conversion_mode=mode)

    # Throttle de progreso: solo escribir en DB cada 2 segundos
    last_write = [0.0]

    try:
        proc = subprocess.Popen(cmd, stderr=subprocess.PIPE,
                                stdout=subprocess.DEVNULL, text=True)
        db_update(job_id, pid=proc.pid)

        for line in proc.stderr:
            if duration > 0 and 'time=' in line:
                now = time.time()
                if now - last_write[0] < 2.0:   # ← máximo 1 escritura cada 2 seg
                    continue
                try:
                    ts = line.split('time=')[1].split(' ')[0].strip()
                    if ts and ts != 'N/A':
                        h, m, s = ts.split(':')
                        secs = float(h)*3600 + float(m)*60 + float(s)
                        db_update(job_id, progress=min(99, int(secs/duration*100)))
                        last_write[0] = now
                except:
                    pass

        proc.wait()
        if proc.returncode == 0:
            db_update(job_id, status='done', progress=100,
                      output_path=output_path,
                      output_name=os.path.basename(output_path))
        else:
            db_update(job_id, status='error', error='FFmpeg terminó con error')

    except Exception as e:
        db_update(job_id, status='error', error=str(e))
    finally:
        if os.path.exists(input_path):
            try: os.remove(input_path)
            except: pass


# ── Nombre limpio ────────────────────────────────────────────────────────────

def clean_output_name(filename, target_ext):
    stem = Path(filename).stem
    stem = re.sub(r'^[a-f0-9-]{8,}_', '', stem).strip()
    stem = re.sub(r'^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$', 'video', stem)
    return (stem or 'video') + '.' + target_ext


# ── Rutas ────────────────────────────────────────────────────────────────────

@app.route('/')
def index():
    return send_from_directory('.', 'index.html')

@app.route('/api/formats')
def get_formats():
    return jsonify(list(SUPPORTED_FORMATS.keys()))

@app.route('/api/queue-status')
def queue_status():
    return jsonify({
        'queued':         conversion_queue.qsize(),
        'active':         MAX_CONCURRENT - conversion_queue.unfinished_tasks if False else '—',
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
        if not f.filename: continue

        job_id      = str(uuid.uuid4())
        ext         = Path(f.filename).suffix or '.bin'
        input_path  = os.path.join(UPLOAD_FOLDER, f'{job_id}{ext}')
        output_name = clean_output_name(f.filename, SUPPORTED_FORMATS[target_format]['ext'])
        output_path = os.path.join(OUTPUT_FOLDER, f'{job_id}_{output_name}')

        db_set(job_id, {
            'id': job_id, 'original_name': f.filename,
            'output_name': output_name, 'status': 'uploading',
            'progress': 0, 'queue_position': 0,
            'target_format': target_format, 'created_at': time.time(),
        })

        f.save(input_path)
        db_update(job_id, status='queued',
                  queue_position=conversion_queue.qsize() + 1)
        conversion_queue.put((job_id, input_path, output_path, target_format, quality))
        job_ids.append(job_id)

    return jsonify({'job_ids': job_ids})

@app.route('/api/status/<job_id>')
def status(job_id):
    job = db_get(job_id)
    if not job: return jsonify({'error': 'Job no encontrado'}), 404
    job['expires_in'] = max(0, int(JOB_TTL - (time.time() - job.get('created_at', time.time()))))
    return jsonify(job)

@app.route('/api/download/<job_id>')
def download(job_id):
    job = db_get(job_id)
    if not job or job.get('status') != 'done':
        return jsonify({'error': 'No disponible'}), 404
    path = job.get('output_path', '')
    if not os.path.exists(path):
        return jsonify({'error': 'Archivo expirado o eliminado'}), 410
    return send_file(path, as_attachment=True, download_name=job['output_name'])

@app.route('/api/cancel/<job_id>', methods=['POST'])
def cancel(job_id):
    job = db_get(job_id)
    if job:
        pid = job.get('pid')
        if pid:
            try: os.kill(pid, 9)
            except: pass
        db_update(job_id, status='cancelled')
    return jsonify({'ok': True})

@app.route('/api/delete/<job_id>', methods=['POST'])
def delete(job_id):
    job = db_get(job_id)
    if job:
        path = job.get('output_path', '')
        if path and os.path.exists(path):
            try: os.remove(path)
            except: pass
        db_delete(job_id)
    return jsonify({'ok': True})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=7860, debug=False)
