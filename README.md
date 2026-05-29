# PostgreSQL → Neo4j 数据同步服务

基于 PostgreSQL 逻辑复制 (WAL) 的实时数据同步服务，将用户关系表同步到 Neo4j 图数据库。

## 项目结构

```
t4/
├── config/
│   └── loader.go              # 配置文件解析 (Go)
├── sync/
│   └── cdc_listener.go        # CDC 监听器 - 监听 PostgreSQL WAL 日志
├── graph/
│   ├── neo4j_client.py        # Neo4j 客户端 (Python, Bolt 协议)
│   └── api_server.py          # Neo4j API 服务 (FastAPI)
├── api/
│   ├── dashboard.tsx          # React 前端仪表板
│   └── package.json           # 前端依赖
├── scripts/
│   └── init_postgres.sql      # PostgreSQL 初始化脚本
├── main.go                    # 主程序入口
├── config.yaml                # 配置文件
├── go.mod                     # Go 依赖
├── requirements.txt           # Python 依赖
└── README.md
```

## 核心特性

### 1. 最终一致性保证
- 使用 MERGE 而非 CREATE 确保操作幂等
- 批量写入失败后自动重试（指数退避）
- 事务级别写入保证原子性

### 2. 断点续传支持
- 定期保存检查点 (LSN + 记录数)
- 重启后从上次成功位置继续同步
- checkpoint.json 文件持久化进度

### 3. 实时监控
- 同步延迟监控 (ms)
- 队列积压数量监控
- 处理记录计数
- 健康状态检测

## 快速开始

### 1. 配置 PostgreSQL

```bash
# 执行初始化脚本
psql -U postgres -d user_db -f scripts/init_postgres.sql

# 修改 pg_hba.conf，允许复制连接
# host replication postgres 127.0.0.1/32 trust

# 重启 PostgreSQL 服务
```

### 2. 启动 Go CDC 监听器

```bash
# 安装依赖
go mod tidy

# 运行主程序
go run main.go
```

### 3. 启动 Neo4j Python 服务

```bash
# 安装依赖
pip install -r requirements.txt

# 启动 API 服务
cd graph && python api_server.py
```

### 4. 启动前端仪表板

```bash
cd api
npm install
npm start
```

## 配置说明 (config.yaml)

```yaml
postgresql:
  host: "localhost"
  port: 5432
  database: "user_db"
  user: "postgres"
  password: "postgres"
  slot_name: "neo4j_sync_slot"       # 复制槽名称
  publication_name: "neo4j_sync_publication"  # 发布名称

neo4j:
  uri: "bolt://localhost:7687"       # Bolt 协议
  username: "neo4j"
  password: "neo4j"
  database: "neo4j"

sync:
  checkpoint_interval: 1000          # 检查点间隔 (ms)
  checkpoint_file: "./checkpoint.json"
  batch_size: 100                     # 批量写入大小
  retry_attempts: 5                   # 重试次数
  retry_delay_ms: 1000                # 重试延迟

api:
  port: 8080                          # Go API 端口
  dashboard_port: 3000                # 前端端口
```

## API 接口

### Go CDC 服务 (端口 8080)

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/api/metrics` | 获取同步指标 |
| POST | `/api/checkpoint/reset` | 重置检查点 |
| POST | `/api/sync/full` | 触发全量同步 |
| GET | `/api/health` | 健康检查 |

### Neo4j Python 服务 (端口 8081)

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/api/write/batch` | 批量写入事件 |
| GET | `/api/status` | 获取同步状态 |
| GET | `/api/user/{id}/relations` | 获取用户关系 |
| POST | `/api/sync/full` | 全量同步 |

## 数据流转

```
PostgreSQL WAL
    ↓ (Logical Replication)
CDC Listener (Go)
    ↓ (解析 WAL)
事件队列
    ↓ (批量处理)
Neo4j Client (Python)
    ↓ (Bolt Protocol)
Neo4j 图数据库
```

## 监控指标说明

| 指标 | 说明 | 阈值 |
|------|------|------|
| LSN | 最后处理的日志序列号 | - |
| Processed Count | 已处理记录总数 | - |
| Queue Size | 待处理队列大小 | >500 警告, >1000 异常 |
| Sync Latency | 同步延迟 | >2s 警告, >5s 异常 |
| Errors Count | 错误计数 | >0 提示 |

## 故障恢复

1. **服务重启**: 自动从 checkpoint.json 恢复，从上次 LSN 继续
2. **写入失败**: 自动重试 5 次，失败后事件放回队列
3. **检查点损坏**: 删除 checkpoint.json 从头开始同步

## 注意事项

1. PostgreSQL 必须设置 `wal_level = logical`
2. 确保有足够的复制槽和发送者数量
3. 复制槽会保留 WAL 日志，需定期监控磁盘空间
4. 生产环境建议使用连接池和限流机制
