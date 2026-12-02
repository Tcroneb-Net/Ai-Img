#!/usr/bin/env python3
# ============================================================
#  ezmaker_scraper_api.py  —  Single-file API + worker + test UI
#
#  INSTALL (once):
#     pip install fastapi uvicorn python-multipart playwright
#     playwright install chromium
#
#  RUN:
#     python ezmaker_scraper_api.py
#     # API      -> http://0.0.0.0:8000
#     # Test UI  -> http://localhost:8000/
#     # Docs     -> http://localhost:8000/docs
#
#  NOTE: Selectors marked "ADJUST" were derived from the page's
#  public HTML structure. If the site changes its UI, open the
#  page in DevTools (Elements tab) and update those strings.
# ============================================================

import asyncio
import base64
import os
import queue
import threading
import time
import uuid
import logging

import requests
from fastapi import FastAPI, UploadFile, Form, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, HTMLResponse

from playwright.async_api import async_playwright

# ------------------------------------------------------------
# CONFIG
# ------------------------------------------------------------
PORT = int(os.getenv("PORT", 8000))
RESULTS_DIR = os.getenv("RESULTS_DIR", "results")
UPLOADS_DIR = os.getenv("UPLOADS_DIR", "uploads")
MAX_FILE_MB = 20
ALLOWED_EXT = (".jpg", ".jpeg", ".png", ".webp")
JOB_TTL_SECONDS = 3600          # keep finished jobs 1 hour
QUEUE_TIMEOUT = 300             # seconds to wait for a free browser slot
GENERATE_TIMEOUT_MS = 300_000   # max wait for result image

TARGET_URL = "https://ezmaker.ai/image-to-image/#img-img"
ASPECT_RATIOS = {"Default", "1:1", "3:2", "2:3", "9:16", "16:9", "3:4", "4:3"}

os.makedirs(RESULTS_DIR, exist_ok=True)
os.makedirs(UPLOADS_DIR, exist_ok=True)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ezmaker-api")

# ------------------------------------------------------------
# SCRAPING WORKER  (Playwright drives the real page)
# ------------------------------------------------------------
class EzmakerWorker:
    """Persistent browser context; one job at a time.
    Browser session keeps cookies/tokens fresh automatically."""

    def __init__(self):
        self._pw = None
        self._browser = None
        self._ctx = None
        self._page = None
        self._lock = threading.Lock()
        self._busy = False

    async def _ensure_page(self):
        if self._page is not None:
            try:
                await self._page.title()
                return self._page
            except Exception:
                log.warning("Page died, recreating browser context...")
                self._page = None
        if self._pw is None:
            self._pw = await async_playwright().start()
        if self._browser is None or not self._browser.is_connected():
            self._browser = await self._pw.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-blink-features=AutomationControlled"],
            )
        if self._ctx is None:
            self._ctx = await self._browser.new_context(
                user_agent=("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                            "AppleWebKit/537.36 (KHTML, like Gecko) "
                            "Chrome/131.0.0.0 Safari/537.36"),
                viewport={"width": 1440, "height": 900},
                locale="en-US",
            )
        self._page = await self._ctx.new_page()
        await self._page.goto(TARGET_URL, wait_until="domcontentloaded", timeout=60_000)
        await self._page.wait_for_timeout(3000)   # let SPA settle
        return self._page

    async def edit(self, image_path: str, prompt: str, aspect: str) -> str:
        async with self._lock:
            if self._busy:
                raise RuntimeError("worker busy")
            self._busy = True
        try:
            page = await self._ensure_page()

            # -- Reload for a clean state each job ------------------
            await page.goto(TARGET_URL, wait_until="domcontentloaded", timeout=60_000)
            await page.wait_for_timeout(2000)

            # -- 1. Upload source image ------------------------------
            # ADJUST: file input selector
            file_input = page.locator("input[type='file']").first
            await file_input.set_input_files(image_path)
            await page.wait_for_timeout(2000)  # thumbnail/preview upload

            # -- 2. Prompt --------------------------------------------
            # ADJUST: prompt textarea selector
            prompt_box = page.locator("textarea").first
            await prompt_box.fill(prompt[:2000])

            # -- 3. Aspect ratio (skip for Default) -------------------
            if aspect != "Default":
                try:
                    # ADJUST: aspect ratio button text
                    await page.locator(f"button:has-text('{aspect}')").first.click(timeout=5000)
                    await page.wait_for_timeout(500)
                except Exception:
                    log.info("aspect %s click failed, leaving default", aspect)

            # -- 4. Generate ------------------------------------------
            # ADJUST: Generate button selector
            await page.locator("button:has-text('Generate')").first.click()
            log.info("generation submitted, waiting for result...")

            # -- 5. Wait for result image ------------------------------
            # ADJUST: selector for the generated result <img>
            result_img = page.locator(
                ".result-image img, img[alt*='result'], "
                "img[src*='output'], img[src*='result']"
            ).first
            await result_img.wait_for(state="visible", timeout=GENERATE_TIMEOUT_MS)
            await page.wait_for_timeout(1500)  # ensure fully rendered

            src = await result_img.get_attribute("src") or ""
            out_path = os.path.join(RESULTS_DIR, f"{uuid.uuid4()}.png")

            if src.startswith("data:"):
                with open(out_path, "wb") as f:
                    f.write(base64.b64decode(src.split(",", 1)[1]))
            else:
                r = requests.get(src, timeout=120)
                r.raise_for_status()
                with open(out_path, "wb") as f:
                    f.write(r.content)

            log.info("result saved -> %s", out_path)
            return out_path
        finally:
            self._busy = False


# ------------------------------------------------------------
# JOB QUEUE  (in-memory; swap for Redis/Celery for scale)
# ------------------------------------------------------------
JOBS: dict[str, dict] = {}           # id -> job record
WORK_QUEUE: "queue.Queue[tuple]" = queue.Queue()
SEMAPHORE_SLOTS = queue.Queue()      # token slots limiting concurrency
MAX_CONCURRENT_BROWSERS = 2          # raise if you have RAM for it

for _ in range(MAX_CONCURRENT_BROWSERS):
    SEMAPHORE_SLOTS.put(_)

# one asyncio loop in a thread drives all Playwright work
LOOP = asyncio.new_event_loop()

def loop_thread():
    asyncio.set_event_loop(LOOP)
    LOOP.run_forever()

threading.Thread(target=loop_thread, daemon=True).start()

WORKER = EzmakerWorker()

def worker_loop():
    while True:
        job_id, image_path, prompt, aspect = WORK_QUEUE.get()
        fut = asyncio.run_coroutine_threadsafe(
            _process_job(job_id, image_path, prompt, aspect), LOOP)
        try:
            fut.result(timeout=GENERATE_TIMEOUT_MS / 1000 + 120)
        except Exception as e:
            JOBS[job_id].update(status="failed", error=f"worker: {e}")

async def _process_job(job_id, image_path, prompt, aspect):
    slot = SEMAPHORE_SLOTS.get()
    try:
        JOBS[job_id]["status"] = "processing"
        path = await WORKER.edit(image_path, prompt, aspect)
        JOBS[job_id].update(status="done", path=path)
    except Exception as e:
        log.exception("job %s failed", job_id)
        JOBS[job_id].update(status="failed", error=str(e))
    finally:
        SEMAPHORE_SLOTS.put(slot)
        try:
            os.remove(image_path)
        except OSError:
            pass

threading.Thread(target=worker_loop, daemon=True).start()

def cleanup_old_jobs():
    now = time.time()
    for jid in list(JOBS):
        j = JOBS[jid]
        if j.get("done_at") and now - j["done_at"] > JOB_TTL_SECONDS:
            p = j.get("path")
            if p:
                try:
                    os.remove(p)
                except OSError:
                    pass
            JOBS.pop(jid, None)

# ------------------------------------------------------------
# FASTAPI APP
# ------------------------------------------------------------
app = FastAPI(title="Image-to-Image Scrape API", version="1.0")

@app.post("/v1/edit-image")
async def edit_image(
    image: UploadFile,
    prompt: str = Form(...),
    aspect: str = Form("Default"),
):
    cleanup_old_jobs()

    if aspect not in ASPECT_RATIOS:
        raise HTTPException(400, f"aspect must be one of {sorted(ASPECT_RATIOS)}")
    if not prompt.strip():
        raise HTTPException(400, "prompt is required")

    ext = os.path.splitext(image.filename or "")[1].lower()
    if ext not in ALLOWED_EXT:
        raise HTTPException(400, f"file type must be one of {ALLOWED_EXT}")

    data = await image.read()
    if len(data) > MAX_FILE_MB * 1024 * 1024:
        raise HTTPException(400, f"file exceeds {MAX_FILE_MB}MB")

    tmp = os.path.join(UPLOADS_DIR, f"{uuid.uuid4()}{ext}")
    with open(tmp, "wb") as f:
        f.write(data)

    job_id = str(uuid.uuid4())
    JOBS[job_id] = {"status": "queued", "path": None, "error": None, "done_at": None}
    WORK_QUEUE.put((job_id, tmp, prompt, aspect))
    return {"job_id": job_id, "status": "queued", "poll": f"/v1/result/{job_id}"}


@app.get("/v1/result/{job_id}")
async def get_result(job_id: str):
    job = JOBS.get(job_id)
    if not job:
        raise HTTPException(404, "unknown job id")
    if job["status"] == "done":
        job["done_at"] = job["done_at"] or time.time()
        return FileResponse(job["path"], media_type="image/png")
    body = {"job_id": job_id, "status": job["status"]}
    if job.get("error"):
        body["error"] = job["error"]
    return JSONResponse(body, status_code=202 if job["status"] != "failed" else 500)


@app.get("/health")
async def health():
    return {"status": "ok", "queued": WORK_QUEUE.qsize(),
            "jobs_active": sum(1 for j in JOBS.values() if j["status"] == "processing")}


# ------------------------------------------------------------
# TEST HTML UI  (served at /)
# ------------------------------------------------------------
TEST_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Image-to-Image API Tester</title>
<style>
 body{font-family:system-ui,sans-serif;max-width:640px;margin:2rem auto;padding:0 1rem;background:#111;color:#eee}
 h1{font-size:1.4rem} label{display:block;margin:.8rem 0 .3rem}
 input,textarea,select{width:100%;padding:.5rem;border-radius:6px;border:1px solid #444;background:#1c1c1c;color:#eee;box-sizing:border-box}
 button{margin-top:1rem;padding:.7rem 1.5rem;border:0;border-radius:6px;background:#4f7cff;color:#fff;font-size:1rem;cursor:pointer}
 button:disabled{opacity:.5}
 #out{margin-top:1.5rem}
 #status{padding:.6rem;border-radius:6px;background:#1c1c1c;margin-top:1rem;white-space:pre-wrap}
 img{max-width:100%;border-radius:8px;margin-top:.8rem}
</style>
</head>
<body>
<h1>Image-to-Image API Tester</h1>
<label>Image (JPG / PNG / WEBP, max 20MB)</label>
<input type="file" id="img" accept=".jpg,.jpeg,.png,.webp">
<label>Prompt</label>
<textarea id="prompt" rows="3" placeholder="e.g. Change the background to a blue sky"></textarea>
<label>Aspect ratio</label>
<select id="aspect">
  <option>Default</option><option>1:1</option><option>3:2</option><option>2:3</option>
  <option>9:16</option><option>16:9</option><option>3:4</option><option>4:3</option>
</select>
<button id="go" onclick="submit()">Generate</button>
<div id="status"></div>
<div id="out"></div>
<script>
async function submit(){
  const img=document.getElementById('img').files[0];
  const prompt=document.getElementById('prompt').value;
  const aspect=document.getElementById('aspect').value;
  const status=document.getElementById('status'), out=document.getElementById('out');
  const btn=document.getElementById('go'); btn.disabled=true; out.innerHTML='';
  if(!img||!prompt.trim()){status.textContent='Need an image and a prompt.';btn.disabled=false;return;}
  status.textContent='Uploading...';
  const fd=new FormData(); fd.append('image',img); fd.append('prompt',prompt); fd.append('aspect',aspect);
  try{
    const r=await fetch('/v1/edit-image',{method:'POST',body:fd});
    const j=await r.json();
    if(!r.ok){status.textContent='Error: '+JSON.stringify(j);btn.disabled=false;return;}
    status.textContent='Queued: '+j.job_id;
    // poll
    while(true){
      await new Promise(r=>setTimeout(r,3000));
      const pr=await fetch('/v1/result/'+j.job_id);
      if(pr.status===202){const pj=await pr.json();status.textContent='Status: '+pj.status;continue;}
      if(pr.ok){
        const blob=await pr.blob();
        status.textContent='Done!';
        out.innerHTML='<img src="'+URL.createObjectURL(blob)+'"><br><a href="'+URL.createObjectURL(blob)+'" download="result.png">Download</a>';
        break;
      }else{
        const ej=await pr.json();status.textContent='Failed: '+(ej.error||pr.status);break;
      }
    }
  }catch(e){status.textContent='Request error: '+e;}
  btn.disabled=false;
}
</script>
</body></html>"""

@app.get("/", response_class=HTMLResponse)
async def index():
    return TEST_HTML


if __name__ == "__main__":
    import uvicorn
    log.info("starting on port %s", PORT)
    uvicorn.run(app, host="0.0.0.0", port=PORT)
