import os
import uuid
import glob
import json
import subprocess
import threading
import time
import signal
from flask import Flask, request, jsonify, send_file, render_template

app = Flask(__name__)
DOWNLOAD_DIR = os.path.join(os.path.dirname(__file__), "downloads")
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

jobs = {}

# Kill a download only if yt-dlp prints nothing for this long (seconds). Large
# downloads can run as long as they keep making progress.
STALL_TIMEOUT = int(os.environ.get("STALL_TIMEOUT", 600))
# Finished files, failed leftovers and job records are deleted after this long.
FILE_TTL = int(os.environ.get("FILE_TTL", 3600))
CLEANUP_INTERVAL = 600


def remove_job_files(job_id):
    for f in glob.glob(os.path.join(DOWNLOAD_DIR, f"{job_id}.*")):
        try:
            os.remove(f)
        except OSError:
            pass


def cleanup_old_downloads(now=None):
    """Delete files and job records older than FILE_TTL.

    Files of downloads still in progress are always kept. Returns the number
    of files removed.
    """
    now = now or time.time()
    active = {jid for jid, j in list(jobs.items()) if j.get("status") == "downloading"}
    removed = 0
    for path in glob.glob(os.path.join(DOWNLOAD_DIR, "*")):
        name = os.path.basename(path)
        if name.split(".", 1)[0] in active or name.startswith("."):
            continue
        try:
            if now - os.path.getmtime(path) > FILE_TTL:
                if os.path.isdir(path):
                    continue
                os.remove(path)
                removed += 1
        except OSError:
            pass
    for jid, job in list(jobs.items()):
        if job.get("status") != "downloading" and now - job.get("finished_at", now) > FILE_TTL:
            jobs.pop(jid, None)
    return removed


def _cleanup_loop():
    while True:
        try:
            cleanup_old_downloads()
        except Exception:
            pass
        time.sleep(CLEANUP_INTERVAL)


threading.Thread(target=_cleanup_loop, daemon=True).start()


def parse_ytdlp_json(stdout):
    """Parse yt-dlp JSON output.

    With ``-j`` yt-dlp prints one JSON object per line. Some extractors
    emit multiple videos even with ``--no-playlist``, so stdout contains
    several objects and a plain ``json.loads`` raises "Extra data".
    Return the first valid object.
    """
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        return json.loads(line)
    raise ValueError("yt-dlp returned no data")


def _to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def update_progress(job, line):
    """Update job progress from a RECLIP_* line printed by yt-dlp.

    Merged downloads fetch several streams (e.g. video then audio), each
    reporting 0-100%. Combine them into one overall percent, and switch to a
    "processing" phase once the last stream is done (merge / mp3 convert).
    """
    if line.startswith("RECLIP_FMT "):
        job["streams"] = max(1, line[len("RECLIP_FMT "):].count("+") + 1)
        return

    parts = line[len("RECLIP_PROG "):].split("|")
    if len(parts) != 5:
        return
    pct_str, speed, eta, status, fmt = parts
    streams = job.get("streams", 1)
    done_fmts = job.setdefault("done_formats", [])
    if fmt not in done_fmts and job.get("current_format") not in (None, fmt):
        done_fmts.append(job["current_format"])
    job["current_format"] = fmt

    pct = _to_float(pct_str.strip().rstrip("%")) or 0.0
    if status == "finished":
        pct = 100.0
        if fmt not in done_fmts:
            done_fmts.append(fmt)
    completed = min(len([f for f in done_fmts if f != fmt]), streams - 1)
    overall = (completed + pct / 100.0) / streams * 100.0

    job["progress"] = round(min(overall, 100.0), 1)
    job["speed"] = _to_float(speed)
    job["eta"] = _to_float(eta)
    job["stream"] = min(completed + 1, streams)
    job["streams"] = streams
    if status == "finished" and len(done_fmts) >= streams:
        job["phase"] = "processing"
        job["progress"] = 100.0
        job["eta"] = None
        job["speed"] = None
    else:
        job["phase"] = "downloading"


def run_download(job_id, url, format_choice, format_id):
    job = jobs[job_id]
    out_template = os.path.join(DOWNLOAD_DIR, f"{job_id}.%(ext)s")

    cmd = ["yt-dlp", "--no-playlist", "-o", out_template]

    if format_choice == "audio":
        cmd += ["-x", "--audio-format", "mp3"]
    elif format_id:
        cmd += ["-f", f"{format_id}+bestaudio/best", "--merge-output-format", "mp4"]
    else:
        cmd += ["-f", "bestvideo+bestaudio/best", "--merge-output-format", "mp4"]

    cmd += [
        "--newline", "--progress", "--no-simulate",
        "--print", "before_dl:RECLIP_FMT %(format_id)s",
        "--progress-template",
        "download:RECLIP_PROG %(progress._percent_str)s|%(progress.speed)s|%(progress.eta)s|%(progress.status)s|%(info.format_id)s",
    ]
    cmd += ["--", url]  # "--" so a URL starting with "-" is never read as an option

    try:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
            start_new_session=True,  # own process group, so ffmpeg children die with it
        )

        def kill_proc():
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                proc.kill()

        timed_out = threading.Event()
        finished = threading.Event()
        last_activity = [time.monotonic()]

        def watchdog():
            while not finished.wait(5):
                if time.monotonic() - last_activity[0] > STALL_TIMEOUT:
                    timed_out.set()
                    kill_proc()
                    return

        threading.Thread(target=watchdog, daemon=True).start()
        last_error = ""
        try:
            for line in proc.stdout:
                last_activity[0] = time.monotonic()
                line = line.strip()
                if line.startswith("RECLIP_"):
                    update_progress(job, line)
                elif line:
                    if line.startswith("ERROR"):
                        last_error = line
                    elif not last_error and not line.startswith("WARNING"):
                        job["last_line"] = line
            proc.wait()
        finally:
            finished.set()
            if proc.poll() is None:
                kill_proc()
                proc.wait()

        if timed_out.is_set():
            raise subprocess.TimeoutExpired(cmd, STALL_TIMEOUT)
        if proc.returncode != 0:
            job["status"] = "error"
            job["error"] = last_error or job.get("last_line") or "Download failed"
            return

        files = glob.glob(os.path.join(DOWNLOAD_DIR, f"{job_id}.*"))
        if not files:
            job["status"] = "error"
            job["error"] = "Download completed but no file was found"
            return

        if format_choice == "audio":
            target = [f for f in files if f.endswith(".mp3")]
            chosen = target[0] if target else files[0]
        else:
            target = [f for f in files if f.endswith(".mp4")]
            chosen = target[0] if target else files[0]

        for f in files:
            if f != chosen:
                try:
                    os.remove(f)
                except OSError:
                    pass

        job["status"] = "done"
        job["file"] = chosen
        ext = os.path.splitext(chosen)[1]
        title = job.get("title", "").strip()
        # Sanitize title for filename
        if title:
            safe_title = "".join(c for c in title if c not in r'\/:*?"<>|').strip()[:100].strip()
            job["filename"] = f"{safe_title}{ext}" if safe_title else os.path.basename(chosen)
        else:
            job["filename"] = os.path.basename(chosen)
    except subprocess.TimeoutExpired:
        job["status"] = "error"
        job["error"] = f"Download stalled (no progress for {max(1, round(STALL_TIMEOUT / 60))} min)"
    except Exception as e:
        job["status"] = "error"
        job["error"] = str(e)
    finally:
        if job.get("status") != "done":
            # Failed or stalled: don't leave .part / fragment files behind.
            if job.get("status") == "downloading":
                job["status"] = "error"
                job["error"] = job.get("error") or "Download failed"
            remove_job_files(job_id)
        job["finished_at"] = time.time()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/info", methods=["POST"])
def get_info():
    data = request.json
    url = data.get("url", "").strip()
    if not url:
        return jsonify({"error": "No URL provided"}), 400

    cmd = ["yt-dlp", "--no-playlist", "-j", "--", url]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if result.returncode != 0:
            return jsonify({"error": result.stderr.strip().split("\n")[-1]}), 400

        info = parse_ytdlp_json(result.stdout)

        # Build quality options — keep best format per resolution
        best_by_height = {}
        for f in info.get("formats", []):
            height = f.get("height")
            if height and f.get("vcodec", "none") != "none":
                tbr = f.get("tbr") or 0
                if height not in best_by_height or tbr > (best_by_height[height].get("tbr") or 0):
                    best_by_height[height] = f

        formats = []
        for height, f in best_by_height.items():
            formats.append({
                "id": f["format_id"],
                "label": f"{height}p",
                "height": height,
            })
        formats.sort(key=lambda x: x["height"], reverse=True)

        return jsonify({
            "title": info.get("title", ""),
            "thumbnail": info.get("thumbnail", ""),
            "duration": info.get("duration"),
            "uploader": info.get("uploader", ""),
            "formats": formats,
        })
    except subprocess.TimeoutExpired:
        return jsonify({"error": "Timed out fetching video info"}), 400
    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.route("/api/playlist", methods=["POST"])
def get_playlist_info():
    data = request.json
    url = data.get("url", "").strip()
    if not url:
        return jsonify({"error": "No URL provided"}), 400

    cmd = ["yt-dlp", "--flat-playlist", "-J", "--", url]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if result.returncode != 0:
            return jsonify({"error": result.stderr.strip().split("\n")[-1]}), 400

        info = json.loads(result.stdout)
        entries = info.get("entries", [])
        urls = [entry.get("url") for entry in entries if entry.get("url")]
        return jsonify({"urls": urls})
    except subprocess.TimeoutExpired:
        return jsonify({"error": "Timed out fetching playlist info"}), 400
    except Exception as e:
        return jsonify({"error": str(e)}), 400


@app.route("/api/download", methods=["POST"])
def start_download():
    data = request.json
    url = data.get("url", "").strip()
    format_choice = data.get("format", "video")
    format_id = data.get("format_id")
    title = data.get("title", "")

    if not url:
        return jsonify({"error": "No URL provided"}), 400

    job_id = uuid.uuid4().hex[:10]
    jobs[job_id] = {"status": "downloading", "url": url, "title": title}

    thread = threading.Thread(target=run_download, args=(job_id, url, format_choice, format_id))
    thread.daemon = True
    thread.start()

    return jsonify({"job_id": job_id})


@app.route("/api/status/<job_id>")
def check_status(job_id):
    job = jobs.get(job_id)
    if not job:
        return jsonify({"error": "Job not found"}), 404
    return jsonify({
        "status": job["status"],
        "error": job.get("error"),
        "filename": job.get("filename"),
        "progress": job.get("progress"),
        "speed": job.get("speed"),
        "eta": job.get("eta"),
        "phase": job.get("phase"),
        "stream": job.get("stream"),
        "streams": job.get("streams"),
    })


@app.route("/api/file/<job_id>")
def download_file(job_id):
    job = jobs.get(job_id)
    if not job or job["status"] != "done":
        return jsonify({"error": "File not ready"}), 404
    if not os.path.exists(job["file"]):
        return jsonify({"error": "File expired, please download again"}), 410
    return send_file(job["file"], as_attachment=True, download_name=job["filename"])


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8899))
    host = os.environ.get("HOST", "127.0.0.1")
    app.run(host=host, port=port)
