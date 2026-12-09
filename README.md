# Grabcase - AI 测试视频存储管理

基于 FastAPI 的 S3 兼容对象存储视频清单、容量统计和下载工具。

## 功能

- 按日期范围扫描对象存储中的日期目录。
- 自动遍历日期目录、设备目录和 `video/` 子目录。
- 支持 S3 ListObjectsV2 分页（`NextContinuationToken`）。
- 汇总视频数量、总容量、平均大小、日期分布和设备分布。
- 按日期区间、设备编号和文件路径筛选视频；日期区间支持只设置开始日期或结束日期，起止日期均包含在结果内。
- 单个视频流式下载，不需要先完整下载到服务端磁盘。
- 导出 CSV。
- 将扫描索引缓存到本地 JSON，重启后可加载上次结果。

## 目录结构

```text
grabcase/
├── app.py
├── requirements.txt
├── .gitignore
└── data/                 # 运行时创建，不提交到 Git
    └── video_inventory.json
```

## 环境要求

- Python 3.10+
- 能够访问配置的 S3 兼容对象存储地址

## 安装与启动

Windows PowerShell：

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python app.py
```

也可以使用：

```bash
uvicorn app:app --host 0.0.0.0 --port 8001
```

浏览器访问：

- 管理页面： http://127.0.0.1:8001
- API 文档： http://127.0.0.1:8001/docs

## 默认对象存储配置

默认地址：

```text
http://192.168.0.138:9009/ai-test-result/
```

默认扫描日期：

- 开始日期：2026-01-01
- 结束日期：2026-12-31

可以通过环境变量覆盖：

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `S3_BASE_URL` | `http://192.168.0.138:9009/ai-test-result/` | Bucket 对象访问基址 |
| `START_DATE` | `20260101` | 默认开始日期 |
| `END_DATE` | `20261231` | 默认结束日期 |
| `S3_MAX_KEYS` | `1000` | 每页请求对象数量 |
| `REQUEST_TIMEOUT` | `30` | 列表请求超时秒数 |
| `DATA_DIR` | `data` | 本地扫描缓存目录 |

PowerShell 示例：

```powershell
$env:S3_BASE_URL = "http://192.168.0.138:9009/ai-test-result/"
python app.py
```

## 扫描逻辑

1. 请求 Bucket 根目录，提取 `CommonPrefixes/Prefix` 中的日期目录。
2. 只保留所选日期范围内的合法 `YYYYMMDD` 日期。
3. 对每个日期查询设备目录。
4. 对每台设备查询 `video/` 子目录。
5. 对 `video/` 使用不带 delimiter 的 ListObjectsV2 查询，获取该前缀下全部对象。
6. 按视频扩展名筛选文件，累计 XML `Size` 字段。

最终下载使用对象 GET 路径：

```text
http://192.168.0.138:9009/ai-test-result/<Key>
```

列表查询时的 `?prefix=<Key>` 是列举对象的查询参数，不是下载文件的必要方式。

## 批量下载

视频列表支持勾选多个文件后批量下载，也支持直接下载当前日期、设备和关键字筛选条件下的全部结果。批量下载以 ZIP 格式输出，并保留对象原始目录结构（日期/设备/video/文件名）。

ZIP 采用分块生成和传输，不会将所有视频文件一次性读入内存。若个别对象下载失败，压缩包中会附带 `_下载失败清单.txt`。批量下载耗时取决于视频总量和对象存储网络速度。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | Web 管理界面 |
| POST | `/api/scan?start_date=20260101&end_date=20261231` | 启动扫描 |
| GET | `/api/status` | 扫描进度 |
| GET | `/api/statistics` | 总体、日期和设备统计 |
| GET | `/api/options` | 日期和设备筛选选项 |
| GET | `/api/videos` | 分页查询视频，支持 `start_date`、`end_date` 日期区间筛选，以及设备、关键字筛选 |
| GET | `/api/download?key=<URL编码后的Key>` | 下载视频 |
| POST | `/api/download/batch` | 将勾选视频或当前筛选结果打包为 ZIP 下载 |
| GET | `/api/export` | 导出 CSV |

### 视频列表日期筛选

视频列表使用独立的开始日期和结束日期筛选，不会改变扫描范围：

- 两个日期都不填写：不限制日期。
- 只填写开始日期：查询该日期及之后的视频。
- 只填写结束日期：查询该日期及之前的视频。
- 两个日期都填写：按包含起止日期的闭区间查询。
- 起始日期晚于结束日期时，页面会提示并阻止查询。

日期筛选会同步作用于列表数量、筛选总容量，以及“下载当前筛选全部”的 ZIP 内容。下载已勾选的视频仍以勾选的文件为准，不受当前筛选条件变化影响。

API 示例：

```text
GET /api/videos?start_date=20260101&end_date=20260131&page=1&page_size=50
GET /api/videos?start_date=20260101
GET /api/videos?end_date=20260131
```

日期参数格式为 `YYYYMMDD`。为兼容原有调用，单日参数 `date=YYYYMMDD` 仍然可用。

## 容量统计口径

- 视频总容量：符合视频扩展名的对象 `Size` 字段求和。
- 平均大小：视频总容量除以视频文件数量。
- 日期容量：按对象 Key 的日期目录汇总。
- 设备容量：按对象 Key 的设备目录汇总。

统计不需要下载视频本体。

## 注意事项

- 运行 Grabcase 的电脑必须能访问对象存储服务。
- 当前实现按匿名可访问的 S3 兼容 HTTP 接口读取对象；如果服务端启用了认证，需要再配置对应认证方式。
- 下载接口只允许下载当前扫描索引中存在的 Key。
- 扫描完成后才会替换上一次成功扫描的缓存；扫描失败不会覆盖旧索引。
- 当前缓存使用 JSON，适合中小规模索引。若后续达到数十万或更多对象，可迁移到 SQLite。
- 运行时缓存目录 `data/` 不应提交到仓库。
