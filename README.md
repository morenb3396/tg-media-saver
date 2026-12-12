# TG & Twitter NAS 媒体自动归档服务

专为个人 NAS 设计的单容器 Docker 服务：通过接入 Telegram Bot（MTProto 协议），把你**转发给机器人的 TG 视频/图片/相册**以及**发送的 Twitter/X 链接**自动下载并按月归档到 NAS 文件夹，同时内置现代极光玻璃风格局域网 Web 管理面板。

## 核心特性

- **高速并行 + 断点续传（支持最大 2GB）**：基于 Telethon MTProto + `cryptg` 加密加速 + `ConnectionTcpAbridged` 多连接流水线分片下载，支持中断/重启后自动断点续传（`.part.json`），无需额外跑 Local Bot API 容器。
- **Telegram 全媒体归档**：支持视频、图片、GIF、相册（Media Group 自动合并为单张任务卡片）、以「文件/原图」发送的图片与视频；文案夹带 Twitter/X 链接自动一并抓取。
- **Twitter/X 全媒体三层引擎**：仅抓取 Twitter/X（`x.com` / `twitter.com` / `t.co` / `fxtwitter` / `vxtwitter`）的视频、GIF 与多图，忽略其他网站链接；支持可选 `cookies.txt` 解锁 NSFW / 需登录推文。
- **纯净 NAS 目录 + 原子落盘 + 智能去重**：
  - 按来源 + 按月分目录：`telegram/YYYY-MM/` 与 `twitter/YYYY-MM/`，跨挂载卷先写隐藏临时文件再原子替换，不触发群晖 Photos / Immich 索引半成品；
  - 文件夹仅存纯净媒体文件（无 `.txt`/`.json` 旁路）；SQLite 记录历史，文件仍在 NAS 上则跳过，被手动删掉则自动重新下载。
- **全功能局域网 Web 面板**：默认 `8080` 端口免密直连，支持**在线填写/修改 Telegram API 凭证并热重连**、实时队列粒子进度条、历史检索、Twitter Cookie 在线编辑热生效与实时日志。
- **NAS 友好**：支持 `PUID` / `PGID` 文件权限映射、时区 `TZ=Asia/Shanghai`，适配软路由/旁路由透明代理直连（也支持在网页端可选填代理地址）。

---

## NAS 一键部署步骤

### 1. 上传并解压部署包

将 `tg-media-saver-docker.tar.gz`（或 `.zip`）上传到 NAS（例如 `/volume1/docker/tg-media-saver`）并解压：

```bash
mkdir -p /volume1/docker/tg-media-saver
tar -xzf tg-media-saver-docker.tar.gz -C /volume1/docker/tg-media-saver
cd /volume1/docker/tg-media-saver
```

### 2. 配置挂载路径与权限（可选配 `.env`）

复制环境变量模板：

```bash
cp .env.example .env
nano .env
```

只需重点确认 NAS 路径与 `PUID`/`PGID`（在 NAS SSH 执行 `id` 查看）：

```env
NAS_DOWNLOAD_DIR=/volume1/video/TG_Saver
NAS_DATA_DIR=/volume1/docker/tg-media-saver/data
PUID=1000
PGID=1000
WEB_PORT=8080
```

> Telegram 凭证（`TG_API_ID` / `TG_API_HASH` / `TG_BOT_TOKEN` / `ALLOWED_USER_IDS`）既可以填在 `.env` 里，也可以**留空直接启动容器**，启动后在浏览器 Web 面板的 **「设置」** 页填写并点击「保存并连接」，会自动持久化到 `/data/config.json`。

### 3. 构建并启动容器

```bash
docker compose up -d --build
```

启动完成后：
- 浏览器访问 `http://<你的NAS局域网IP>:8080` 打开管理面板；
- 在「设置」里确认 Bot 已在线（或填写凭证后点「保存并连接」）；
- 在 Telegram 私聊机器人发送 `/start` 或直接转发视频/推文链接即可开始自动归档。

---

## 配置 Twitter/X Cookie（可选，用于 NSFW / 需登录推文）

以下任意一种方式均可立即热生效，无需重启容器：
1. **Web 面板**：打开 `http://<NAS_IP>:8080` → 「Cookie」标签 → 粘贴 Netscape 格式 Cookie → 保存。
2. **Telegram 直发**：直接把浏览器导出的 `cookies.txt` 文件发给机器人。
3. **手动放入目录**：放到挂载的 `${NAS_DATA_DIR}/cookies.txt`。

## 维护与更新

定期重建镜像即可拉取最新版 `yt-dlp` 与 `gallery-dl`（`/data` 与 `/downloads` 数据均在卷外持久化，不受影响）：

```bash
docker compose build --no-cache && docker compose up -d
```
