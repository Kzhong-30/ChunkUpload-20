import uuid
import hashlib
import shutil
import logging
import json
import psutil
from datetime import datetime, timedelta
from pathlib import Path
from contextlib import asynccontextmanager
import asyncio
import aiofiles
from fastapi import FastAPI, UploadFile, File, Form, HTTPException
from fastapi.responses import FileResponse, HTMLResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

UPLOAD_DIR = Path("uploads")
FILES_DIR = UPLOAD_DIR / "files"
OLD_CHUNKS_DIR = UPLOAD_DIR / "chunks"
SESSION_FILE = UPLOAD_DIR / "sessions.json"
SESSION_FILE_TMP = UPLOAD_DIR / "sessions.json.tmp"
CHUNK_SIZE = 5 * 1024 * 1024
MAX_FILE_SIZE = 10 * 1024 * 1024 * 1024
CLEANUP_INTERVAL_HOURS = 1
SESSION_EXPIRE_HOURS = 24
SESSION_SAVE_DELAY = 2.0

for directory in [UPLOAD_DIR, FILES_DIR]:
    directory.mkdir(parents=True, exist_ok=True)

upload_sessions = {}
session_lock = asyncio.Lock()
save_scheduled = False


def calculate_file_hash(file_path: Path) -> str:
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()


def calculate_bytes_hash(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def check_disk_space(required_bytes: int) -> bool:
    disk = psutil.disk_usage(str(UPLOAD_DIR.absolute()))
    return disk.free > required_bytes * 1.5


async def save_sessions():
    global save_scheduled
    async with session_lock:
        serializable = {}
        for upload_id, session in upload_sessions.items():
            serializable[upload_id] = {
                "filename": session["filename"],
                "filesize": session["filesize"],
                "chunkSize": session["chunkSize"],
                "totalChunks": session["totalChunks"],
                "uploaded_chunks": list(session["uploaded_chunks"]),
                "created_at": session["created_at"].isoformat()
            }
        async with aiofiles.open(SESSION_FILE_TMP, "w") as f:
            await f.write(json.dumps(serializable))
        SESSION_FILE_TMP.replace(SESSION_FILE)
        save_scheduled = False


async def schedule_save_sessions():
    global save_scheduled
    if not save_scheduled:
        save_scheduled = True
        await asyncio.sleep(SESSION_SAVE_DELAY)
        await save_sessions()


async def load_sessions():
    if not SESSION_FILE.exists():
        return
    try:
        async with aiofiles.open(SESSION_FILE, "r") as f:
            content = await f.read()
            data = json.loads(content)
            for upload_id, session in data.items():
                upload_sessions[upload_id] = {
                    "filename": session["filename"],
                    "filesize": session["filesize"],
                    "chunkSize": session["chunkSize"],
                    "totalChunks": session["totalChunks"],
                    "uploaded_chunks": set(session["uploaded_chunks"]),
                    "created_at": datetime.fromisoformat(session["created_at"])
                }
        logger.info(f"Loaded {len(upload_sessions)} sessions from disk")
    except Exception as e:
        logger.error(f"Failed to load sessions: {e}")


async def cleanup_old_uploads():
    cutoff_time = datetime.now() - timedelta(hours=SESSION_EXPIRE_HOURS)
    to_remove = []
    
    async with session_lock:
        for upload_id, session in upload_sessions.items():
            if session["created_at"] < cutoff_time:
                to_remove.append(upload_id)
        
        for upload_id in to_remove:
            del upload_sessions[upload_id]
    
    for upload_id in to_remove:
        session_dir = UPLOAD_DIR / upload_id
        if session_dir.exists():
            shutil.rmtree(session_dir)
    
    if to_remove:
        asyncio.create_task(schedule_save_sessions())
        logger.info(f"Cleaned up {len(to_remove)} expired sessions")


async def cleanup_old_chunks_dir():
    if OLD_CHUNKS_DIR.exists():
        try:
            shutil.rmtree(OLD_CHUNKS_DIR)
            logger.info("Cleaned up old chunks directory")
        except Exception as e:
            logger.warning(f"Failed to clean up old chunks directory: {e}")


async def periodic_cleanup():
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL_HOURS * 3600)
        await cleanup_old_uploads()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await cleanup_old_chunks_dir()
    await load_sessions()
    await cleanup_old_uploads()
    cleanup_task = asyncio.create_task(periodic_cleanup())
    logger.info("Application startup complete")
    yield
    cleanup_task.cancel()
    await save_sessions()
    logger.info("Application shutdown complete")


app = FastAPI(title="大文件断点续传 API", lifespan=lifespan)


@app.post("/upload/init")
async def init_upload(filename: str = Form(...), filesize: int = Form(...), chunkSize: int = Form(CHUNK_SIZE)):
    if filesize > MAX_FILE_SIZE:
        raise HTTPException(status_code=400, detail=f"File too large. Max size: {MAX_FILE_SIZE/1024/1024/1024}GB")
    
    if not check_disk_space(filesize):
        raise HTTPException(status_code=507, detail="Insufficient disk space")
    
    upload_id = str(uuid.uuid4())
    total_chunks = (filesize + chunkSize - 1) // chunkSize
    
    session_dir = UPLOAD_DIR / upload_id
    session_dir.mkdir(parents=True, exist_ok=True)
    
    async with session_lock:
        upload_sessions[upload_id] = {
            "filename": filename,
            "filesize": filesize,
            "chunkSize": chunkSize,
            "totalChunks": total_chunks,
            "uploaded_chunks": set(),
            "created_at": datetime.now()
        }
    
    asyncio.create_task(schedule_save_sessions())
    logger.info(f"Initialized upload: {upload_id}, filename: {filename}, size: {filesize}, chunks: {total_chunks}")
    
    return {
        "uploadId": upload_id,
        "totalChunks": total_chunks
    }


@app.post("/upload/chunk/{upload_id}/{chunk_index}")
async def upload_chunk(upload_id: str, chunk_index: int, chunk: UploadFile = File(...), chunkHash: str = Form(...)):
    async with session_lock:
        if upload_id not in upload_sessions:
            raise HTTPException(status_code=404, detail="Upload session not found")
        
        session = upload_sessions[upload_id]
    
    if chunk_index < 0 or chunk_index >= session["totalChunks"]:
        raise HTTPException(status_code=400, detail="Invalid chunk index")
    
    chunk_path = UPLOAD_DIR / upload_id / f"chunk_{chunk_index}"
    
    calculated_hash = hashlib.md5()
    async with aiofiles.open(chunk_path, "wb") as f:
        while True:
            chunk_data = await chunk.read(4096)
            if not chunk_data:
                break
            calculated_hash.update(chunk_data)
            await f.write(chunk_data)
    
    if calculated_hash.hexdigest() != chunkHash:
        if chunk_path.exists():
            chunk_path.unlink()
        logger.warning(f"Chunk hash mismatch: {upload_id} chunk {chunk_index}")
        raise HTTPException(status_code=400, detail="Chunk hash mismatch")
    
    async with session_lock:
        session["uploaded_chunks"].add(chunk_index)
    
    asyncio.create_task(schedule_save_sessions())
    logger.debug(f"Uploaded chunk {chunk_index} for {upload_id}")
    return {"status": "success", "chunkIndex": chunk_index}


@app.get("/upload/progress/{upload_id}")
async def get_upload_progress(upload_id: str):
    async with session_lock:
        if upload_id not in upload_sessions:
            raise HTTPException(status_code=404, detail="Upload session not found")
        
        session = upload_sessions[upload_id]
        uploaded_count = len(session["uploaded_chunks"])
        percentage = (uploaded_count / session["totalChunks"]) * 100
    
    return {
        "uploadId": upload_id,
        "filename": session["filename"],
        "filesize": session["filesize"],
        "uploadedChunks": sorted(list(session["uploaded_chunks"])),
        "percentage": round(percentage, 2),
        "totalChunks": session["totalChunks"]
    }


@app.post("/upload/merge/{upload_id}")
async def merge_chunks(upload_id: str, fileHash: str = Form(...)):
    async with session_lock:
        if upload_id not in upload_sessions:
            raise HTTPException(status_code=404, detail="Upload session not found")
        
        session = upload_sessions[upload_id]
    
    if len(session["uploaded_chunks"]) != session["totalChunks"]:
        raise HTTPException(status_code=400, detail="Not all chunks uploaded")
    
    if not check_disk_space(session["filesize"]):
        raise HTTPException(status_code=507, detail="Insufficient disk space")
    
    final_filename = f"{uuid.uuid4()}_{session['filename']}"
    final_path = FILES_DIR / final_filename
    
    logger.info(f"Merging {session['totalChunks']} chunks for {upload_id}")
    
    try:
        async with aiofiles.open(final_path, "wb") as outfile:
            for i in range(session["totalChunks"]):
                chunk_path = UPLOAD_DIR / upload_id / f"chunk_{i}"
                async with aiofiles.open(chunk_path, "rb") as infile:
                    while True:
                        chunk_data = await infile.read(4096)
                        if not chunk_data:
                            break
                        await outfile.write(chunk_data)
        
        calculated_hash = calculate_file_hash(final_path)
        if calculated_hash != fileHash:
            final_path.unlink()
            logger.error(f"File hash mismatch for {upload_id}")
            raise HTTPException(status_code=422, detail="File hash mismatch")
        
        session_dir = UPLOAD_DIR / upload_id
        if session_dir.exists():
            shutil.rmtree(session_dir)
        
        async with session_lock:
            del upload_sessions[upload_id]
        
        asyncio.create_task(schedule_save_sessions())
        logger.info(f"Successfully merged file: {final_filename}")
        
        return {
            "url": f"/files/{final_filename}",
            "filename": session["filename"]
        }
    except Exception as e:
        if final_path.exists():
            final_path.unlink()
        logger.error(f"Merge failed for {upload_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Merge failed: {str(e)}")


@app.post("/upload/cancel/{upload_id}")
async def cancel_upload(upload_id: str):
    session_dir = UPLOAD_DIR / upload_id
    if session_dir.exists():
        shutil.rmtree(session_dir)
    
    session_existed = False
    async with session_lock:
        if upload_id in upload_sessions:
            del upload_sessions[upload_id]
            session_existed = True
    
    if session_existed:
        asyncio.create_task(schedule_save_sessions())
        logger.info(f"Cancelled upload: {upload_id}")
    
    return {"status": "success", "message": "Upload cancelled"}


@app.get("/files/{filename}")
async def download_file(filename: str):
    if ".." in filename or "/" in filename or "\\" in filename:
        raise HTTPException(status_code=400, detail="Invalid filename")
    
    file_path = FILES_DIR / filename
    if not file_path.exists():
        raise HTTPException(status_code=404, detail="File not found")
    
    original_name = filename.split("_", 1)[1] if "_" in filename else filename
    return FileResponse(file_path, filename=original_name)


@app.get("/", response_class=HTMLResponse)
async def root():
    html_content = """
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>大文件断点续传测试</title>
    <style>
        body { font-family: Arial, sans-serif; max-width: 800px; margin: 50px auto; padding: 20px; }
        .upload-area { border: 2px dashed #ccc; padding: 40px; text-align: center; border-radius: 10px; }
        .upload-area.dragover { border-color: #2196F3; background: #E3F2FD; }
        .progress-bar { width: 100%; height: 30px; background: #eee; border-radius: 15px; overflow: hidden; margin: 20px 0; }
        .progress-fill { height: 100%; background: #4CAF50; width: 0%; transition: width 0.3s; }
        .status { margin: 10px 0; padding: 10px; border-radius: 5px; }
        .success { background: #DFF0D8; color: #3C763D; }
        .error { background: #F2DEDE; color: #A94442; }
        button { padding: 10px 20px; margin: 5px; cursor: pointer; }
        #fileInput { display: none; }
        .file-info { margin: 15px 0; padding: 15px; background: #f5f5f5; border-radius: 5px; }
    </style>
</head>
<body>
    <h1>大文件断点续传测试</h1>
    
    <div class="upload-area" id="uploadArea">
        <p>拖拽文件到此处或</p>
        <button onclick="document.getElementById('fileInput').click()">选择文件</button>
        <input type="file" id="fileInput">
    </div>
    
    <div id="fileInfo" class="file-info" style="display:none;"></div>
    
    <div class="progress-bar">
        <div class="progress-fill" id="progressFill"></div>
    </div>
    
    <div id="status"></div>
    
    <div id="controls" style="display:none;">
        <button id="startBtn">开始上传</button>
        <button id="pauseBtn">暂停</button>
        <button id="cancelBtn">取消</button>
    </div>
    
    <div id="result"></div>

    <script>
        const CHUNK_SIZE = 5 * 1024 * 1024;
        let file = null;
        let uploadId = localStorage.getItem('lastUploadId');
        let isPaused = false;
        let isUploading = false;
        let uploadedChunks = new Set();

        const uploadArea = document.getElementById('uploadArea');
        const fileInput = document.getElementById('fileInput');
        const fileInfo = document.getElementById('fileInfo');
        const progressFill = document.getElementById('progressFill');
        const status = document.getElementById('status');
        const controls = document.getElementById('controls');
        const result = document.getElementById('result');

        uploadArea.addEventListener('dragover', (e) => {
            e.preventDefault();
            uploadArea.classList.add('dragover');
        });

        uploadArea.addEventListener('dragleave', () => {
            uploadArea.classList.remove('dragover');
        });

        uploadArea.addEventListener('drop', (e) => {
            e.preventDefault();
            uploadArea.classList.remove('dragover');
            if (e.dataTransfer.files.length) {
                handleFileSelect(e.dataTransfer.files[0]);
            }
        });

        fileInput.addEventListener('change', (e) => {
            if (e.target.files.length) {
                handleFileSelect(e.target.files[0]);
            }
        });

        function handleFileSelect(selectedFile) {
            file = selectedFile;
            fileInfo.style.display = 'block';
            fileInfo.innerHTML = `
                <strong>文件名:</strong> ${file.name}<br>
                <strong>大小:</strong> ${(file.size / 1024 / 1024).toFixed(2)} MB<br>
                <strong>分片大小:</strong> ${(CHUNK_SIZE / 1024 / 1024).toFixed(2)} MB<br>
                <strong>总分片数:</strong> ${Math.ceil(file.size / CHUNK_SIZE)}
            `;
            controls.style.display = 'block';
            result.innerHTML = '';
            progressFill.style.width = '0%';
            uploadedChunks.clear();
            
            if (uploadId) {
                status.innerHTML = '<div class="status">检查之前的上传进度...</div>';
                checkProgress();
            }
        }

        async function calculateMD5(chunk) {
            const buffer = await chunk.arrayBuffer();
            const hashBuffer = await crypto.subtle.digest('MD5', buffer);
            const hashArray = Array.from(new Uint8Array(hashBuffer));
            return hashArray.map(b => b.toString(16).padStart(2, '0')).join('');
        }

        async function initUpload() {
            const formData = new FormData();
            formData.append('filename', file.name);
            formData.append('filesize', file.size);
            formData.append('chunkSize', CHUNK_SIZE);

            const response = await fetch('/upload/init', {
                method: 'POST',
                body: formData
            });
            const data = await response.json();
            uploadId = data.uploadId;
            localStorage.setItem('lastUploadId', uploadId);
            return data;
        }

        async function uploadChunk(chunkIndex, chunk) {
            const chunkHash = await calculateMD5(chunk);
            const formData = new FormData();
            formData.append('chunk', chunk, `chunk_${chunkIndex}`);
            formData.append('chunkHash', chunkHash);

            const response = await fetch(`/upload/chunk/${uploadId}/${chunkIndex}`, {
                method: 'POST',
                body: formData
            });

            if (!response.ok) {
                throw new Error(`分片 ${chunkIndex} 上传失败`);
            }
            return response.json();
        }

        async function checkProgress() {
            try {
                const response = await fetch(`/upload/progress/${uploadId}`);
                const data = await response.json();
                uploadedChunks = new Set(data.uploadedChunks);
                const percent = Math.round((uploadedChunks.size / data.totalChunks) * 100);
                progressFill.style.width = `${percent}%`;
                status.innerHTML = `<div class="status">已恢复 ${percent}%，点击开始上传继续</div>`;
            } catch {
                uploadId = null;
                localStorage.removeItem('lastUploadId');
            }
        }

        async function calculateFileMD5(file) {
            const chunkSize = 2 * 1024 * 1024;
            const chunks = Math.ceil(file.size / chunkSize);
            const md5 = createMD5();
            
            for (let i = 0; i < chunks; i++) {
                const start = i * chunkSize;
                const end = Math.min(start + chunkSize, file.size);
                const chunk = file.slice(start, end);
                const buffer = await chunk.arrayBuffer();
                md5.update(buffer);
            }
            return md5.digest();
        }

        function createMD5() {
            function addLength(str, len) {
                while (str.length < len) str = '0' + str;
                return str;
            }

            function wordToHex(word) {
                let hex = '';
                for (let i = 0; i < 4; i++) {
                    const byte = (word >> (i * 8)) & 0xFF;
                    hex += addLength(byte.toString(16), 2);
                }
                return hex;
            }

            function md5cycle(x, k) {
                let a = x[0], b = x[1], c = x[2], d = x[3];

                function F(x, y, z) { return (x & y) | ((~x) & z); }
                function G(x, y, z) { return (x & z) | (y & (~z)); }
                function H(x, y, z) { return x ^ y ^ z; }
                function I(x, y, z) { return y ^ (x | (~z)); }
                function rotateLeft(x, n) { return (x << n) | (x >>> (32 - n)); }
                function op(a, b, c, d, k, s, ac, f) {
                    a = (a + f(b, c, d) + k + ac) | 0;
                    a = rotateLeft(a, s);
                    a = (a + b) | 0;
                    return a;
                }

                a = op(a, b, c, d, k[0], 7, 0xd76aa478, F);
                d = op(d, a, b, c, k[1], 12, 0xe8c7b756, F);
                c = op(c, d, a, b, k[2], 17, 0x242070db, F);
                b = op(b, c, d, a, k[3], 22, 0xc1bdceee, F);
                a = op(a, b, c, d, k[4], 7, 0xf57c0faf, F);
                d = op(d, a, b, c, k[5], 12, 0x4787c62a, F);
                c = op(c, d, a, b, k[6], 17, 0xa8304613, F);
                b = op(b, c, d, a, k[7], 22, 0xfd469501, F);
                a = op(a, b, c, d, k[8], 7, 0x698098d8, F);
                d = op(d, a, b, c, k[9], 12, 0x8b44f7af, F);
                c = op(c, d, a, b, k[10], 17, 0xffff5bb1, F);
                b = op(b, c, d, a, k[11], 22, 0x895cd7be, F);
                a = op(a, b, c, d, k[12], 7, 0x6b901122, F);
                d = op(d, a, b, c, k[13], 12, 0xfd987193, F);
                c = op(c, d, a, b, k[14], 17, 0xa679438e, F);
                b = op(b, c, d, a, k[15], 22, 0x49b40821, F);

                a = op(a, b, c, d, k[1], 5, 0xf61e2562, G);
                d = op(d, a, b, c, k[6], 9, 0xc040b340, G);
                c = op(c, d, a, b, k[11], 14, 0x265e5a51, G);
                b = op(b, c, d, a, k[0], 20, 0xe9b6c7aa, G);
                a = op(a, b, c, d, k[5], 5, 0xd62f105d, G);
                d = op(d, a, b, c, k[10], 9, 0x02441453, G);
                c = op(c, d, a, b, k[15], 14, 0xd8a1e681, G);
                b = op(b, c, d, a, k[4], 20, 0xe7d3fbc8, G);
                a = op(a, b, c, d, k[9], 5, 0x21e1cde6, G);
                d = op(d, a, b, c, k[14], 9, 0xc33707d6, G);
                c = op(c, d, a, b, k[3], 14, 0xf4d50d87, G);
                b = op(b, c, d, a, k[8], 20, 0x455a14ed, G);
                a = op(a, b, c, d, k[13], 5, 0xa9e3e905, G);
                d = op(d, a, b, c, k[2], 9, 0xfcefa3f8, G);
                c = op(c, d, a, b, k[7], 14, 0x676f02d9, G);
                b = op(b, c, d, a, k[12], 20, 0x8d2a4c8a, G);

                a = op(a, b, c, d, k[5], 4, 0xfffa3942, H);
                d = op(d, a, b, c, k[8], 11, 0x8771f681, H);
                c = op(c, d, a, b, k[11], 16, 0x6d9d6122, H);
                b = op(b, c, d, a, k[14], 23, 0xfde5380c, H);
                a = op(a, b, c, d, k[1], 4, 0xa4beea44, H);
                d = op(d, a, b, c, k[4], 11, 0x4bdecfa9, H);
                c = op(c, d, a, b, k[7], 16, 0xf6bb4b60, H);
                b = op(b, c, d, a, k[10], 23, 0xbebfbc70, H);
                a = op(a, b, c, d, k[13], 4, 0x289b7ec6, H);
                d = op(d, a, b, c, k[0], 11, 0xeaa127fa, H);
                c = op(c, d, a, b, k[3], 16, 0xd4ef3085, H);
                b = op(b, c, d, a, k[6], 23, 0x04881d05, H);
                a = op(a, b, c, d, k[9], 4, 0xd9d4d039, H);
                d = op(d, a, b, c, k[12], 11, 0xe6db99e5, H);
                c = op(c, d, a, b, k[15], 16, 0x1fa27cf8, H);
                b = op(b, c, d, a, k[2], 23, 0xc4ac5665, H);

                a = op(a, b, c, d, k[0], 6, 0xf4292244, I);
                d = op(d, a, b, c, k[7], 10, 0x432aff97, I);
                c = op(c, d, a, b, k[14], 15, 0xab9423a7, I);
                b = op(b, c, d, a, k[5], 21, 0xfc93a039, I);
                a = op(a, b, c, d, k[12], 6, 0x655b59c3, I);
                d = op(d, a, b, c, k[3], 10, 0x8f0ccc92, I);
                c = op(c, d, a, b, k[10], 15, 0xffeff47d, I);
                b = op(b, c, d, a, k[1], 21, 0x85845dd1, I);
                a = op(a, b, c, d, k[8], 6, 0x6fa87e4f, I);
                d = op(d, a, b, c, k[15], 10, 0xfe2ce6e0, I);
                c = op(c, d, a, b, k[6], 15, 0xa3014314, I);
                b = op(b, c, d, a, k[13], 21, 0x4e0811a1, I);
                a = op(a, b, c, d, k[4], 6, 0xf7537e82, I);
                d = op(d, a, b, c, k[11], 10, 0xbd3af235, I);
                c = op(c, d, a, b, k[2], 15, 0x2ad7d2bb, I);
                b = op(b, c, d, a, k[9], 21, 0xeb86d391, I);

                x[0] = (a + x[0]) | 0;
                x[1] = (b + x[1]) | 0;
                x[2] = (c + x[2]) | 0;
                x[3] = (d + x[3]) | 0;
            }

            let state = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
            let buffer = new Uint8Array();
            let length = 0;

            return {
                update: function(arrayBuffer) {
                    const data = new Uint8Array(arrayBuffer);
                    const newBuffer = new Uint8Array(buffer.length + data.length);
                    newBuffer.set(buffer);
                    newBuffer.set(data, buffer.length);
                    buffer = newBuffer;
                    length += data.length * 8;

                    while (buffer.length >= 64) {
                        const chunk = buffer.slice(0, 64);
                        buffer = buffer.slice(64);
                        
                        const words = [];
                        for (let i = 0; i < 64; i += 4) {
                            words.push(
                                (chunk[i]) |
                                (chunk[i + 1] << 8) |
                                (chunk[i + 2] << 16) |
                                (chunk[i + 3] << 24)
                            );
                        }
                        md5cycle(state, words);
                    }
                },
                digest: function() {
                    const pad = new Uint8Array(64);
                    pad[0] = 0x80;
                    
                    const padLen = (length + 64) & ~0x1F8;
                    const padBytes = ((padLen - length - 64) >>> 3) + 8;
                    
                    this.update(pad.slice(0, padBytes - 8));
                    
                    const lenBytes = new Uint8Array(8);
                    for (let i = 0; i < 8; i++) {
                        lenBytes[i] = (length >>> (i * 8)) & 0xFF;
                    }
                    this.update(lenBytes);
                    
                    return wordToHex(state[0]) + wordToHex(state[1]) + 
                           wordToHex(state[2]) + wordToHex(state[3]);
                }
            };
        }

        async function mergeChunks() {
            const fileHash = await calculateFileMD5(file);
            const formData = new FormData();
            formData.append('fileHash', fileHash);

            const response = await fetch(`/upload/merge/${uploadId}`, {
                method: 'POST',
                body: formData
            });

            if (!response.ok) {
                throw new Error('文件合并失败');
            }
            return response.json();
        }

        async function startUpload() {
            if (!file) return;
            
            isPaused = false;
            isUploading = true;
            document.getElementById('startBtn').disabled = true;
            
            try {
                if (!uploadId) {
                    status.innerHTML = '<div class="status">初始化上传...</div>';
                    await initUpload();
                }

                const progress = await fetch(`/upload/progress/${uploadId}`).then(r => r.json());
                uploadedChunks = new Set(progress.uploadedChunks);
                
                const totalChunks = Math.ceil(file.size / CHUNK_SIZE);
                
                for (let i = 0; i < totalChunks; i++) {
                    if (isPaused) break;
                    
                    if (uploadedChunks.has(i)) continue;
                    
                    const start = i * CHUNK_SIZE;
                    const end = Math.min(start + CHUNK_SIZE, file.size);
                    const chunk = file.slice(start, end);
                    
                    status.innerHTML = `<div class="status">正在上传分片 ${i + 1}/${totalChunks}...</div>`;
                    
                    await uploadChunk(i, chunk);
                    uploadedChunks.add(i);
                    
                    const percent = Math.round((uploadedChunks.size / totalChunks) * 100);
                    progressFill.style.width = `${percent}%`;
                }

                if (!isPaused) {
                    status.innerHTML = '<div class="status">正在合并分片...</div>';
                    const resultData = await mergeChunks();
                    
                    localStorage.removeItem('lastUploadId');
                    uploadId = null;
                    
                    status.innerHTML = '<div class="status success">上传成功！</div>';
                    result.innerHTML = `
                        <div class="success status">
                            <strong>文件上传成功！</strong><br>
                            文件名: ${resultData.filename}<br>
                            下载地址: <a href="${resultData.url}" target="_blank">${resultData.url}</a>
                        </div>
                    `;
                    isUploading = false;
                    document.getElementById('startBtn').disabled = false;
                }

            } catch (error) {
                status.innerHTML = `<div class="status error">${error.message}</div>`;
                isUploading = false;
                document.getElementById('startBtn').disabled = false;
            }
        }

        async function cancelUpload() {
            if (!uploadId) return;
            
            try {
                await fetch(`/upload/cancel/${uploadId}`, { method: 'POST' });
            } catch (error) {
                console.error('Cancel error:', error);
            }
            
            uploadId = null;
            localStorage.removeItem('lastUploadId');
            uploadedChunks.clear();
            progressFill.style.width = '0%';
            status.innerHTML = '<div class="status">上传已取消</div>';
            isUploading = false;
            isPaused = false;
            document.getElementById('startBtn').disabled = false;
        }

        document.getElementById('startBtn').addEventListener('click', startUpload);
        document.getElementById('pauseBtn').addEventListener('click', () => {
            isPaused = true;
            isUploading = false;
            document.getElementById('startBtn').disabled = false;
            status.innerHTML = '<div class="status">已暂停，点击"开始上传"继续</div>';
        });
        document.getElementById('cancelBtn').addEventListener('click', cancelUpload);
    </script>
</body>
</html>
    """
    return HTMLResponse(content=html_content)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
