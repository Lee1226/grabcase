import csv
import io
import json
import os
import re
import threading
import queue
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path
from urllib.parse import quote, parse_qs

import requests
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, StreamingResponse

BASE_URL = os.getenv("S3_BASE_URL", "http://192.168.0.138:9009/ai-test-result/").rstrip("/") + "/"
DEFAULT_START_DATE = os.getenv("START_DATE", "20260101")
DEFAULT_END_DATE = os.getenv("END_DATE", "20261231")
MAX_KEYS = int(os.getenv("S3_MAX_KEYS", "1000"))
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "30"))
VIDEO_EXTENSIONS = {".mp4", ".avi", ".mov", ".mkv", ".webm", ".flv", ".wmv", ".m4v"}
NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)
CACHE_FILE = DATA_DIR / "video_inventory.json"

app = FastAPI(title="AI测试视频存储管理", description="扫描 S3 兼容对象存储中的视频文件，统计容量并提供下载。", version="1.0.0")
records_lock = threading.RLock()
scan_lock = threading.Lock()
video_records = []
scan_status = {
    "running": False, "completed": False, "message": "尚未扫描", "error": None,
    "total_dates": 0, "processed_dates": 0, "total_devices": 0,
    "processed_devices": 0, "video_count": 0,
    "start_date": DEFAULT_START_DATE, "end_date": DEFAULT_END_DATE,
}

def make_session():
    session = requests.Session()
    session.headers.update({"User-Agent": "grabcase-video-inventory/1.0"})
    return session

def validate_date(value):
    if not re.fullmatch(r"\d{8}", value):
        raise ValueError(f"日期格式必须为 YYYYMMDD：{value}")
    datetime.strptime(value, "%Y%m%d")
    return value

def list_objects(prefix="", delimiter="/"):
    """List S3 objects and common prefixes, following continuation tokens."""
    result = {"prefixes": [], "contents": []}
    token = None
    while True:
        params = {"list-type": "2", "max-keys": MAX_KEYS, "prefix": prefix}
        if delimiter is not None:
            params["delimiter"] = delimiter
        if token:
            params["continuation-token"] = token
        with make_session() as session:
            response = session.get(BASE_URL, params=params, timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
        root = ET.fromstring(response.content)
        for node in root.findall("s3:CommonPrefixes/s3:Prefix", NS):
            if node.text:
                result["prefixes"].append(node.text.strip())
        for item in root.findall("s3:Contents", NS):
            def text_of(tag):
                node = item.find(f"s3:{tag}", NS)
                return node.text.strip() if node is not None and node.text else ""
            result["contents"].append({
                "key": text_of("Key"),
                "last_modified": text_of("LastModified"),
                "size_bytes": int(text_of("Size") or 0),
                "etag": text_of("ETag"),
            })
        truncated = root.find("s3:IsTruncated", NS)
        if truncated is None or (truncated.text or "").lower() != "true":
            break
        next_token = root.find("s3:NextContinuationToken", NS)
        if next_token is None or not next_token.text:
            raise RuntimeError(f"Prefix={prefix} 返回 IsTruncated=true，但缺少 NextContinuationToken；为避免统计不完整，已终止扫描。")
        token = next_token.text
    return result

def get_dates(start_date, end_date):
    listing = list_objects(prefix="", delimiter="/")
    dates = set()
    for prefix in listing["prefixes"]:
        date = prefix.rstrip("/")
        if not re.fullmatch(r"\d{8}", date):
            continue
        try:
            datetime.strptime(date, "%Y%m%d")
        except ValueError:
            continue
        if start_date <= date <= end_date:
            dates.add(date)
    return sorted(dates)

def get_device_prefixes(date):
    return list_objects(prefix=f"{date}/", delimiter="/")["prefixes"]

def get_video_prefix(device_prefix):
    listing = list_objects(prefix=device_prefix, delimiter="/")
    for prefix in listing["prefixes"]:
        if prefix.rstrip("/").split("/")[-1].lower() == "video":
            return prefix
    return None

def get_video_files(video_prefix):
    listing = list_objects(prefix=video_prefix, delimiter=None)
    return [item for item in listing["contents"] if Path(item["key"]).suffix.lower() in VIDEO_EXTENSIONS]

def calculate_statistics(items):
    total_bytes = sum(x["size_bytes"] for x in items)
    return {
        "total_videos": len(items),
        "total_size_bytes": total_bytes,
        "total_size_mb": round(total_bytes / 1024**2, 2),
        "total_size_gb": round(total_bytes / 1024**3, 3),
        "average_size_mb": round(total_bytes / len(items) / 1024**2, 2) if items else 0,
        "total_dates": len({x["date"] for x in items}),
        "total_devices": len({x["device_id"] for x in items}),
        "largest_video": max(items, key=lambda x: x["size_bytes"], default=None),
    }

def grouped_statistics(items, field):
    grouped = {}
    for item in items:
        key = item[field]
        bucket = grouped.setdefault(key, {"name": key, "video_count": 0, "size_bytes": 0})
        bucket["video_count"] += 1
        bucket["size_bytes"] += item["size_bytes"]
    result = []
    for bucket in grouped.values():
        bucket["size_mb"] = round(bucket["size_bytes"] / 1024**2, 2)
        bucket["size_gb"] = round(bucket["size_bytes"] / 1024**3, 3)
        result.append(bucket)
    return sorted(result, key=lambda x: x["name"] if field == "date" else x["size_bytes"], reverse=(field != "date"))

def filter_video_items(items, start_date="", end_date="", device_id="", keyword="", date=""):
    """Apply the same date/device/keyword filters to list and batch-download requests."""
    try:
        if date:
            validate_date(date)
        if start_date:
            validate_date(start_date)
        if end_date:
            validate_date(end_date)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if start_date and end_date and start_date > end_date:
        raise HTTPException(status_code=400, detail="开始日期不能晚于结束日期")
    if date:
        items = [x for x in items if x["date"] == date]
    if start_date:
        items = [x for x in items if x["date"] >= start_date]
    if end_date:
        items = [x for x in items if x["date"] <= end_date]
    if device_id:
        items = [x for x in items if x["device_id"] == device_id]
    if keyword:
        needle = keyword.casefold()
        items = [x for x in items if needle in x["key"].casefold()]
    return items

def save_cache(items):
    temp = CACHE_FILE.with_suffix(".tmp")
    temp.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(temp, CACHE_FILE)

def load_cache():
    global video_records
    if CACHE_FILE.exists():
        try:
            loaded = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(loaded, list):
                with records_lock:
                    video_records = loaded
                scan_status.update({"completed": True, "message": "已加载上次扫描缓存", "video_count": len(loaded)})
        except (OSError, json.JSONDecodeError):
            scan_status["message"] = "缓存读取失败，请重新扫描"

def perform_scan(start_date, end_date):
    global video_records
    found = []
    scan_status.update({
        "running": True, "completed": False, "error": None, "message": "正在获取日期目录",
        "total_dates": 0, "processed_dates": 0, "total_devices": 0,
        "processed_devices": 0, "video_count": 0,
        "start_date": start_date, "end_date": end_date,
    })
    try:
        dates = get_dates(start_date, end_date)
        scan_status["total_dates"] = len(dates)
        for date in dates:
            scan_status["message"] = f"正在扫描日期：{date}"
            devices = get_device_prefixes(date)
            scan_status["total_devices"] += len(devices)
            for device_prefix in devices:
                device_id = device_prefix.rstrip("/").split("/")[-1]
                scan_status["message"] = f"正在扫描：{date} / {device_id}"
                video_prefix = get_video_prefix(device_prefix)
                if video_prefix:
                    for video in get_video_files(video_prefix):
                        found.append({"date": date, "device_id": device_id, **video})
                scan_status["processed_devices"] += 1
                scan_status["video_count"] = len(found)
            scan_status["processed_dates"] += 1
        with records_lock:
            video_records = found
            save_cache(found)
        scan_status.update({"running": False, "completed": True, "message": "扫描完成", "video_count": len(found)})
    except Exception as exc:
        scan_status.update({"running": False, "completed": False, "message": f"扫描失败：{exc}", "error": str(exc)})
    finally:
        scan_status["running"] = False

@app.on_event("startup")
def startup():
    load_cache()

@app.post("/api/scan")
def start_scan(start_date: str = Query(DEFAULT_START_DATE), end_date: str = Query(DEFAULT_END_DATE)):
    try:
        validate_date(start_date)
        validate_date(end_date)
        if start_date > end_date:
            raise ValueError("开始日期不能晚于结束日期")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    if not scan_lock.acquire(blocking=False):
        raise HTTPException(status_code=409, detail="已有扫描任务正在运行")
    def worker():
        try:
            perform_scan(start_date, end_date)
        finally:
            scan_lock.release()
    threading.Thread(target=worker, daemon=True).start()
    return {"success": True, "message": "扫描任务已启动"}

@app.get("/api/status")
def get_status():
    return dict(scan_status)

@app.get("/api/statistics")
def get_statistics():
    with records_lock:
        items = list(video_records)
    stats = calculate_statistics(items)
    stats["date_statistics"] = grouped_statistics(items, "date")
    stats["device_statistics"] = grouped_statistics(items, "device_id")
    return stats

@app.get("/api/options")
def get_options():
    with records_lock:
        items = list(video_records)
    return {"dates": sorted({x["date"] for x in items}), "devices": sorted({x["device_id"] for x in items})}

@app.get("/api/videos")
def get_videos(start_date: str = "", end_date: str = "", device_id: str = "", keyword: str = "", date: str = "", page: int = Query(1, ge=1), page_size: int = Query(50, ge=1, le=500)):
    with records_lock:
        items = list(video_records)
    items = filter_video_items(items, start_date, end_date, device_id, keyword, date)
    items.sort(key=lambda x: (x["date"], x["device_id"], x["key"]))
    total = len(items)
    offset = (page - 1) * page_size
    return {"total": total, "page": page, "page_size": page_size, "filtered_size_bytes": sum(x["size_bytes"] for x in items), "items": items[offset:offset + page_size]}

@app.post("/api/download/batch")
async def download_batch(request: Request):
    """将选中视频或当前筛选结果打包为 ZIP，并以分块方式输出。"""
    raw_body = (await request.body()).decode("utf-8", errors="replace")
    form = parse_qs(raw_body, keep_blank_values=True)
    keys = form.get("keys", [])
    all_filtered = form.get("all_filtered", ["false"])[0].lower() == "true"
    date = form.get("date", [""])[0].strip()
    start_date = form.get("start_date", [""])[0].strip()
    end_date = form.get("end_date", [""])[0].strip()
    device_id = form.get("device_id", [""])[0].strip()
    keyword = form.get("keyword", [""])[0].strip()

    with records_lock:
        inventory = list(video_records)

    if all_filtered:
        items = filter_video_items(inventory, start_date, end_date, device_id, keyword, date)
    else:
        if not keys:
            raise HTTPException(status_code=400, detail="请先勾选要下载的视频")
        requested = set(keys)
        available = {x["key"]: x for x in inventory}
        missing = requested - available.keys()
        if missing:
            raise HTTPException(status_code=400, detail=f"有 {len(missing)} 个文件不在当前扫描清单中，请刷新列表后重试")
        items = [available[key] for key in keys]

    if not items:
        raise HTTPException(status_code=400, detail="当前条件下没有可下载的视频")

    # ZIP 文件使用原始对象 Key 作为归档路径，保留日期/设备/video 目录结构。
    output_queue = queue.Queue(maxsize=4)
    stop_event = threading.Event()
    sentinel = object()
    chunk_size = 256 * 1024

    class QueueWriter:
        def __init__(self):
            self.buffer = bytearray()
            self.position = 0

        def writable(self):
            return True

        def seekable(self):
            return False

        def tell(self):
            return self.position

        def write(self, data):
            if stop_event.is_set():
                return len(data)
            self.position += len(data)
            self.buffer.extend(data)
            while len(self.buffer) >= chunk_size and not stop_event.is_set():
                chunk = bytes(self.buffer[:chunk_size])
                del self.buffer[:chunk_size]
                while not stop_event.is_set():
                    try:
                        output_queue.put(chunk, timeout=0.5)
                        break
                    except queue.Full:
                        continue
            return len(data)

        def flush(self):
            if self.buffer and not stop_event.is_set():
                chunk = bytes(self.buffer)
                self.buffer.clear()
                while not stop_event.is_set():
                    try:
                        output_queue.put(chunk, timeout=0.5)
                        break
                    except queue.Full:
                        continue

    def create_archive():
        writer = QueueWriter()
        failures = []
        try:
            with zipfile.ZipFile(writer, mode="w", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
                for index, item in enumerate(items, start=1):
                    if stop_event.is_set():
                        break
                    key = item["key"]
                    upstream = None
                    try:
                        url = BASE_URL + quote(key, safe="/")
                        with make_session() as session:
                            upstream = session.get(url, stream=True, timeout=(10, 120))
                            upstream.raise_for_status()
                            with archive.open(key, mode="w") as target:
                                for chunk in upstream.iter_content(chunk_size=1024 * 1024):
                                    if stop_event.is_set():
                                        break
                                    if chunk:
                                        target.write(chunk)
                    except Exception as exc:
                        failures.append(f"{key}\t{exc}")
                    finally:
                        if upstream is not None:
                            upstream.close()
                if failures and not stop_event.is_set():
                    archive.writestr("_下载失败清单.txt", "\n".join(failures))
            writer.flush()
        except Exception:
            # 客户端中断时停止生产；其他归档异常会结束流。
            pass
        finally:
            while not stop_event.is_set():
                try:
                    output_queue.put(sentinel, timeout=0.5)
                    break
                except queue.Full:
                    continue

    def stream_archive():
        producer = threading.Thread(target=create_archive, daemon=True)
        producer.start()
        try:
            while True:
                chunk = output_queue.get()
                if chunk is sentinel:
                    break
                yield chunk
        finally:
            stop_event.set()
            producer.join(timeout=5)

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    headers = {"Content-Disposition": f"attachment; filename=grabcase_videos_{stamp}.zip"}
    return StreamingResponse(stream_archive(), media_type="application/zip", headers=headers)


@app.get("/api/download")
def download_video(key: str):
    if not key or key.startswith("/") or "\\" in key or any(part in {".", ".."} for part in key.split("/")):
        raise HTTPException(status_code=400, detail="非法文件路径")
    with records_lock:
        record = next((x for x in video_records if x["key"] == key), None)
    if record is None:
        raise HTTPException(status_code=404, detail="文件不在当前扫描清单中")
    url = BASE_URL + quote(key, safe="/")
    try:
        upstream = make_session().get(url, stream=True, timeout=(10, 120))
        upstream.raise_for_status()
    except requests.RequestException as exc:
        raise HTTPException(status_code=502, detail=f"对象存储下载失败：{exc}")
    filename = key.rsplit("/", 1)[-1]
    def body():
        try:
            for chunk in upstream.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    yield chunk
        finally:
            upstream.close()
    headers = {"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"}
    headers["Content-Length"] = str(record["size_bytes"])
    return StreamingResponse(body(), media_type="application/octet-stream", headers=headers)

@app.get("/api/export")
def export_csv():
    with records_lock:
        items = list(video_records)
    output = io.StringIO()
    fields = ["date", "device_id", "key", "last_modified", "size_bytes", "size_mb", "etag"]
    writer = csv.DictWriter(output, fieldnames=fields)
    writer.writeheader()
    for item in items:
        writer.writerow({**item, "size_mb": round(item["size_bytes"] / 1024**2, 2)})
    content = "\ufeff" + output.getvalue()
    return StreamingResponse(iter([content]), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": "attachment; filename=video_inventory.csv"})

HTML = r"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI测试视频存储管理</title>
<style>
:root{font-family:"Microsoft YaHei",Arial,sans-serif;color:#243247;background:#f4f6f9}*{box-sizing:border-box}body{margin:0}.top{height:62px;background:#fff;border-bottom:1px solid #e5eaf0;display:flex;align-items:center;padding:0 28px;font-size:19px;font-weight:650}main{max-width:1600px;margin:auto;padding:24px}.stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:15px}.card,.panel{background:#fff;border:1px solid #e6ebf1;border-radius:9px}.card{padding:19px}.muted{color:#78869a;font-size:13px}.num{font-size:27px;font-weight:650;margin-top:10px;overflow-wrap:anywhere}.panel{padding:20px;margin-top:18px}.heading{font-size:16px;font-weight:650;margin-bottom:17px}.filters{display:flex;gap:13px;align-items:end;flex-wrap:wrap}.field{display:flex;flex-direction:column;gap:6px}label{font-size:12px;color:#6e7b8e}input,select{height:37px;border:1px solid #d9e0e9;border-radius:5px;padding:0 10px;background:white;min-width:150px;color:#263449}button{height:37px;padding:0 16px;border:0;border-radius:5px;background:#2563eb;color:white;cursor:pointer}button.gray{background:#64748b}button.green{background:#138a63}button:disabled{opacity:.55;cursor:not-allowed}.status{font-size:13px;color:#64748b;margin-top:15px}.track{height:7px;background:#edf1f6;border-radius:8px;overflow:hidden;margin-top:9px}.bar{height:100%;width:0;background:#3478e5;transition:width .25s}.summary{display:flex;gap:22px;flex-wrap:wrap;font-size:13px;color:#6e7b8e;margin:16px 0}.tablewrap{overflow:auto}table{border-collapse:collapse;width:100%;font-size:13px;white-space:nowrap}th{text-align:left;background:#f7f9fc;color:#68768a;font-weight:550}th,td{padding:12px;border-bottom:1px solid #edf0f4}tr:hover td{background:#fafbfd}.filename{max-width:440px;overflow:hidden;text-overflow:ellipsis}a{color:#2563eb;text-decoration:none}.pages{display:flex;align-items:center;justify-content:flex-end;gap:12px;margin-top:15px;font-size:13px}.chartrow{display:flex;align-items:center;gap:12px;margin:11px 0;font-size:12px}.chartlabel{width:140px;overflow:hidden;text-overflow:ellipsis}.charttrack{flex:1;background:#edf1f6;height:12px;border-radius:8px;overflow:hidden}.chartfill{height:100%;background:#4382e8}.chartvalue{width:130px;text-align:right;color:#58677d}@media(max-width:850px){main{padding:12px}.stats{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:480px){.num{font-size:21px}.top{padding:0 15px}}
</style></head><body><header class="top">AI 测试视频存储管理</header><main>
<section class="stats"><div class="card"><div class="muted">视频文件总数</div><div class="num" id="totalVideos">0</div></div><div class="card"><div class="muted">视频总容量</div><div class="num" id="totalSize">0 GB</div></div><div class="card"><div class="muted">涉及日期</div><div class="num" id="totalDates">0</div></div><div class="card"><div class="muted">涉及设备</div><div class="num" id="totalDevices">0</div></div></section>
<section class="panel"><div class="heading">扫描条件</div><div class="filters"><div class="field"><label>开始日期</label><input type="date" id="startDate" value="2026-01-01"></div><div class="field"><label>结束日期</label><input type="date" id="endDate" value="2026-12-31"></div><button id="scanBtn" onclick="startScan()">开始扫描</button><button class="gray" onclick="refreshAll()">刷新统计</button><button class="green" onclick="location.href='/api/export'">导出 CSV</button></div><div class="status" id="status">尚未扫描</div><div class="track"><div class="bar" id="bar"></div></div></section>
<section class="panel"><div class="heading">视频文件列表</div><div class="filters"><div class="field"><label>开始日期</label><input type="date" id="filterStartDate"></div><div class="field"><label>结束日期</label><input type="date" id="filterEndDate"></div><div class="field"><label>设备编号</label><select id="deviceFilter" onchange="loadVideos()"><option value="">全部设备</option></select></div><div class="field"><label>文件名或路径</label><input id="keyword" placeholder="输入关键字" onkeydown="if(event.key==='Enter')loadVideos()"></div><button onclick="loadVideos()">查询</button></div><div class="filters" style="margin-top:14px"><button class="gray" onclick="selectCurrentPage()">全选本页</button><button class="gray" onclick="clearSelection()">取消选择</button><button class="green" id="downloadSelectedBtn" onclick="downloadSelected()">下载已选（0）</button><button class="green" onclick="downloadFiltered()">下载当前筛选全部</button><span class="muted" id="selectionInfo">已选择 0 个视频</span></div><div class="summary"><span id="count">共 0 个视频</span><span id="pageSizeTotal">筛选总容量：0 MB</span></div><div class="tablewrap"><table><thead><tr><th><input type="checkbox" id="pageSelectAll" aria-label="全选本页" onchange="toggleCurrentPage(this.checked)" style="min-width:auto;height:auto"></th><th>日期</th><th>设备编号</th><th>视频文件名</th><th>文件大小</th><th>最后修改时间</th><th>操作</th></tr></thead><tbody id="videoRows"><tr><td colspan="7" style="text-align:center">暂无数据，请先扫描</td></tr></tbody></table></div><div class="pages"><span id="pageInfo">第 1 页</span><button class="gray" onclick="changePage(-1)">上一页</button><button class="gray" onclick="changePage(1)">下一页</button></div></section>
<section class="panel"><div class="heading">按日期统计视频容量</div><div id="dateChart" class="muted">暂无数据</div></section><section class="panel"><div class="heading">按设备统计视频容量（前 20 名）</div><div id="deviceChart" class="muted">暂无数据</div></section>
</main><script>
let page=1,total=0;const pageSize=50;const selectedKeys=new Set();const $=id=>document.getElementById(id);
function esc(v){return String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));}
function size(n){if(n>=1073741824)return(n/1073741824).toFixed(3)+" GB";if(n>=1048576)return(n/1048576).toFixed(2)+" MB";if(n>=1024)return(n/1024).toFixed(2)+" KB";return n+" B";}
function dateFmt(v){return v.replace(/^(\d{4})(\d{2})(\d{2})$/,"$1-$2-$3");}
async function startScan(){const start=$("startDate").value.replaceAll("-",""),end=$("endDate").value.replaceAll("-","");if(!start||!end||start>end){alert("请检查日期范围");return;}$("scanBtn").disabled=true;$("status").textContent="正在启动扫描…";$("bar").style.width="0%";try{const r=await fetch("/api/scan?start_date="+start+"&end_date="+end,{method:"POST"});const d=await r.json();if(!r.ok)throw Error(d.detail||"启动失败");poll();}catch(e){alert(e.message);$("scanBtn").disabled=false;}}
async function poll(){try{const r=await fetch("/api/status"),s=await r.json(),p=s.total_dates?Math.round(s.processed_dates/s.total_dates*100):0;$("status").textContent=s.message+"｜日期 "+s.processed_dates+"/"+s.total_dates+"｜设备 "+s.processed_devices+"/"+s.total_devices+"｜视频 "+s.video_count;$("bar").style.width=(s.running?p:(s.completed?100:0))+"%";if(s.running){setTimeout(poll,1000);return;}$("scanBtn").disabled=false;if(s.completed)await refreshAll();else alert(s.message);}catch(e){console.error(e);setTimeout(poll,2500);}}
async function refreshAll(){await loadStats();await loadOptions();page=1;await fetchVideos();}
async function loadStats(){const r=await fetch("/api/statistics"),d=await r.json();$("totalVideos").textContent=d.total_videos.toLocaleString();$("totalSize").textContent=d.total_size_gb.toFixed(3)+" GB";$("totalDates").textContent=d.total_dates;$("totalDevices").textContent=d.total_devices;chart("dateChart",d.date_statistics,"date");chart("deviceChart",d.device_statistics,"device_id");}
function chart(id,items,kind){const root=$(id);if(!items.length){root.textContent="暂无数据";return;}const list=kind==="device_id"?items.slice(0,20):items,max=Math.max(...list.map(x=>x.size_bytes),1);root.innerHTML=list.map(x=>'<div class="chartrow"><div class="chartlabel" title="'+esc(x.name)+'">'+esc(kind==="date"?dateFmt(x.name):x.name)+'</div><div class="charttrack"><div class="chartfill" style="width:'+(x.size_bytes/max*100)+'%"></div></div><div class="chartvalue">'+size(x.size_bytes)+'（'+x.video_count+' 个）</div></div>').join("");}
async function loadOptions(){const r=await fetch("/api/options"),d=await r.json();$("deviceFilter").innerHTML='<option value="">全部设备</option>'+d.devices.map(x=>'<option value="'+esc(x)+'">'+esc(x)+'</option>').join("");}
async function loadVideos(){const start=$("filterStartDate").value.replaceAll("-",""),end=$("filterEndDate").value.replaceAll("-","");if(start&&end&&start>end){alert("开始日期不能晚于结束日期");return;}page=1;clearSelection();await fetchVideos();}
async function fetchVideos(){const p=new URLSearchParams({start_date:$("filterStartDate").value.replaceAll("-",""),end_date:$("filterEndDate").value.replaceAll("-",""),device_id:$("deviceFilter").value,keyword:$("keyword").value,page:String(page),page_size:String(pageSize)}),r=await fetch("/api/videos?"+p),d=await r.json();total=d.total;$("count").textContent="共 "+d.total+" 个视频";$("pageSizeTotal").textContent="筛选总容量："+size(d.filtered_size_bytes);if(!d.items.length){$("videoRows").innerHTML='<tr><td colspan="7" style="text-align:center">暂无视频数据</td></tr>';}else{$("videoRows").innerHTML=d.items.map(x=>{const filename=x.key.split("/").pop();return '<tr><td><input type="checkbox" class="video-check" data-key="'+esc(x.key)+'" '+(selectedKeys.has(x.key)?'checked':'')+' onchange="toggleVideo(this)" style="min-width:auto;height:auto"></td><td>'+esc(dateFmt(x.date))+'</td><td>'+esc(x.device_id)+'</td><td class="filename" title="'+esc(x.key)+'">'+esc(filename)+'</td><td>'+size(x.size_bytes)+'</td><td>'+esc(x.last_modified)+'</td><td><a href="/api/download?key='+encodeURIComponent(x.key)+'">下载</a></td></tr>';}).join("");}$("pageInfo").textContent="第 "+page+" 页 / 共 "+Math.max(1,Math.ceil(total/pageSize))+" 页";updateSelectionUI();}
function toggleVideo(input){if(input.checked)selectedKeys.add(input.dataset.key);else selectedKeys.delete(input.dataset.key);updateSelectionUI();}
function toggleCurrentPage(checked){document.querySelectorAll(".video-check").forEach(input=>{input.checked=checked;if(checked)selectedKeys.add(input.dataset.key);else selectedKeys.delete(input.dataset.key);});updateSelectionUI();}
function selectCurrentPage(){toggleCurrentPage(true);}
function clearSelection(){selectedKeys.clear();const header=$("pageSelectAll");if(header)header.checked=false;updateSelectionUI();}
function updateSelectionUI(){const count=selectedKeys.size;$("selectionInfo").textContent="已选择 "+count+" 个视频";$("downloadSelectedBtn").textContent="下载已选（"+count+"）";$("downloadSelectedBtn").disabled=count===0;const checks=[...document.querySelectorAll(".video-check")];const header=$("pageSelectAll");if(header)header.checked=checks.length>0&&checks.every(x=>x.checked);}
function submitBatchDownload(fields){const form=document.createElement("form");form.method="POST";form.action="/api/download/batch";form.style.display="none";for(const [name,value] of Object.entries(fields)){if(Array.isArray(value)){for(const item of value){const input=document.createElement("input");input.type="hidden";input.name=name;input.value=item;form.appendChild(input);}}else{const input=document.createElement("input");input.type="hidden";input.name=name;input.value=value;form.appendChild(input);}}document.body.appendChild(form);form.submit();form.remove();}
function downloadSelected(){if(!selectedKeys.size){alert("请先勾选视频");return;}submitBatchDownload({keys:[...selectedKeys]});}
function downloadFiltered(){if(!total){alert("当前筛选条件下没有视频");return;}const start=$("filterStartDate").value.replaceAll("-",""),end=$("filterEndDate").value.replaceAll("-","");if(start&&end&&start>end){alert("开始日期不能晚于结束日期");return;}if(!confirm("将下载当前筛选条件下的全部 "+total+" 个视频，可能需要较长时间，是否继续？"))return;submitBatchDownload({all_filtered:"true",start_date:start,end_date:end,device_id:$("deviceFilter").value,keyword:$("keyword").value});}
async function changePage(delta){const max=Math.max(1,Math.ceil(total/pageSize));if(page+delta<1||page+delta>max)return;page+=delta;await fetchVideos();}
async function init(){try{await refreshAll();const r=await fetch("/api/status"),s=await r.json();if(s.running){$("scanBtn").disabled=true;poll();}else if(s.completed){$("status").textContent=s.message;$("bar").style.width="100%";}}catch(e){console.error("初始化失败",e);}}
init();
</script></body></html>"""

@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(HTML)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8001, reload=False)
