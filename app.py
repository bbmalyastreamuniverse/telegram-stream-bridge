"""
BBMALYA Telegram Streaming Bridge - Production
Deployable to Railway/Render for WordPress streaming
"""
import os
import json
import hashlib
import time
import tempfile
import asyncio
from flask import Flask, Response, request, abort, jsonify, redirect
from functools import wraps
from pyrogram import Client

app = Flask(__name__)

# Configuration from environment
CHUNK_SIZE = 512 * 1024  # 512KB
SECRET_KEY = os.environ.get("BRIDGE_SECRET", "bbmalya_secret_key")
TOKEN_EXPIRY = int(os.environ.get("TOKEN_EXPIRY", "3600"))
API_ID = os.environ.get("TELEGRAM_API_ID")
API_HASH = os.environ.get("TELEGRAM_API_HASH")
SESSION_STRING = os.environ.get("TELEGRAM_SESSION_STRING")

# Global client
tg_client = None

def get_client():
    """Get Pyrogram client (creates on first use)"""
    global tg_client
    
    if tg_client is None and SESSION_STRING:
        tg_client = Client(
            "bridge",
            api_id=int(API_ID),
            api_hash=API_HASH,
            session_string=SESSION_STRING,
            in_memory=True
        )
    
    return tg_client

def generate_token(file_id: str) -> str:
    """Generate signed token"""
    timestamp = int(time.time())
    data = f"{file_id}:{timestamp}:{SECRET_KEY}"
    sig = hashlib.sha256(data.encode()).hexdigest()[:16]
    return f"{timestamp}:{sig}"

def verify_token(file_id: str, token: str) -> bool:
    """Verify token"""
    try:
        ts, sig = token.split(":")
        if time.time() - int(ts) > TOKEN_EXPIRY:
            return False
        data = f"{file_id}:{ts}:{SECRET_KEY}"
        return sig == hashlib.sha256(data.encode()).hexdigest()[:16]
    except:
        return False

def require_token(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if os.environ.get("SKIP_TOKEN_CHECK") == "1":
            return f(*args, **kwargs)
        file_id = kwargs.get("file_id", "")
        token = request.args.get("token", "")
        if not verify_token(file_id, token):
            abort(403, "Invalid token")
        return f(*args, **kwargs)
    return decorated

@app.route("/")
def index():
    return jsonify({
        "service": "BBMALYA Streaming Bridge",
        "status": "online",
        "version": "2.1.0"
    })

@app.route("/health")
def health():
    return jsonify({"status": "healthy"})

@app.route("/token/<file_id>")
def get_token_endpoint(file_id: str):
    """Get streaming token"""
    token = generate_token(file_id)
    base_url = request.host_url.rstrip("/")
    
    return jsonify({
        "file_id": file_id,
        "token": token,
        "stream_url": f"{base_url}/stream/{file_id}?token={token}",
        "expires_in": TOKEN_EXPIRY
    })

@app.route("/stream/<file_id>")
@require_token
def stream_video(file_id: str):
    """Stream video from Telegram"""
    client = get_client()
    
    if not client:
        abort(500, "Telegram client not configured")
    
    try:
        # Run async download in sync context
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        
        async def download():
            async with client:
                # Download to temp file
                with tempfile.NamedTemporaryFile(delete=False, suffix=".mp4") as f:
                    temp_path = f.name
                
                await client.download_media(file_id, file_name=temp_path)
                return temp_path
        
        temp_path = loop.run_until_complete(download())
        loop.close()
        
        # Stream the file
        def generate():
            try:
                with open(temp_path, "rb") as f:
                    while chunk := f.read(CHUNK_SIZE):
                        yield chunk
            finally:
                os.unlink(temp_path)
        
        file_size = os.path.getsize(temp_path)
        
        # Handle range requests
        range_header = request.headers.get("Range")
        
        if range_header:
            # Parse range
            ranges = range_header.replace("bytes=", "").split("-")
            start = int(ranges[0])
            end = int(ranges[1]) if ranges[1] else file_size - 1
            
            def generate_range():
                try:
                    with open(temp_path, "rb") as f:
                        f.seek(start)
                        remaining = end - start + 1
                        while remaining > 0:
                            chunk_size = min(CHUNK_SIZE, remaining)
                            chunk = f.read(chunk_size)
                            if not chunk:
                                break
                            yield chunk
                            remaining -= len(chunk)
                finally:
                    os.unlink(temp_path)
            
            return Response(
                generate_range(),
                status=206,
                mimetype="video/mp4",
                headers={
                    "Content-Range": f"bytes {start}-{end}/{file_size}",
                    "Accept-Ranges": "bytes",
                    "Content-Length": str(end - start + 1),
                    "Access-Control-Allow-Origin": "*"
                }
            )
        
        return Response(
            generate(),
            mimetype="video/mp4",
            headers={
                "Accept-Ranges": "bytes",
                "Content-Length": str(file_size),
                "Access-Control-Allow-Origin": "*",
                "Cache-Control": "public, max-age=86400"
            }
        )
        
    except Exception as e:
        app.logger.error(f"Stream error: {e}")
        abort(500, f"Streaming error: {str(e)}")

@app.route("/info/<file_id>")
def file_info(file_id: str):
    return jsonify({
        "file_id": file_id,
        "status": "available",
        "get_token": f"/token/{file_id}"
    })

@app.after_request
def cors(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Range"
    return response

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)
