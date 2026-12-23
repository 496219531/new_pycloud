# pycloud-parallel

`pycloud-parallel` 当前定位：

1. 主功能：多节点/跨集群任务与服务调度（ControlPlane + NodeControl）
2. 执行入口：`Service`、`TaskPool`、`JobQueue`

更细一点的边界建议这样理解：

1. `Task Mode`
   - 面向子任务执行层
   - 更适合 CPU 密集型子任务、批量任务分发、长耗时数据处理
2. `JobQueue Mode`
   - 面向大任务排队与单活调度
   - 大任务排到后，再展开成 subtasks 交给执行层
3. `Service Mode`
   - 面向可寻址、常驻的服务会话
   - 更适合内部 RPC、轻量状态服务、稳定路由的函数调用
   - 当前本质仍是“函数执行服务”，不是标准 ASGI/WSGI 网络服务运行时
4. `External Web Layer`
   - 如果需要真正的轻网络服务，建议独立使用 `FastAPI/Flask + uvicorn/gunicorn`
   - 该层负责 HTTP API、鉴权、参数校验、编排与聚合
  - 重计算下沉到 `JobQueue Mode + TaskPool`，内部函数调用下沉到 `Service Mode`

## 安装

默认安装即包含集群控制面所需依赖：

```bash
pip install pycloud-parallel
```

## JobQueue 断点恢复

用 `pycloudctl start-job-orchestrator` 启动的独立编排器默认在运行目录的 `.pycloud_jobs/` 下保存状态，子目录由服务名、节点 ID 和控制面地址决定。使用相同配置重新启动后，可用原来的 `job_id` 查询作业，无需再次提交。直接使用 `JobQueueManager` 时，可传入 `state_dir` 或设置 `PYCLOUD_JOB_STATE_DIR`。以下示例显式指定持久化目录。

```bash
export PYCLOUD_JOB_STATE_DIR="$HOME/pycloud-state/funds"
pycloudctl start-job-orchestrator --target local
```

请使用可信、私有的本机持久化目录，每个目录只允许一个编排器写入。目录内含代码、输入、计算结果和 Python pickle 快照，恢复时会反序列化。不要加载他人提供的状态目录。将 `PYCLOUD_JOB_STATE_DIR` 设为空字符串可关闭恢复。

- 排队顺序、取消和终态会保留。停止编排器会中断在跑的作业，下次启动继续运行。显式取消的作业不会重跑。终态记录和文件沿用 `PYCLOUD_JOB_QUEUE_RETENTION_SEC` 的保留期，默认一小时。
- 首次派发前，编排器会完整遍历有限的任务生成器，保存按原始索引排列的任务清单、作业参数和全局输入。清单写完前中断时会重新生成。打包提交的代码随清单保存。本地模块导入模式要求入口模块不变，外部依赖和引用数据仍需可用。
- SQLite WAL 保存调度状态和文件索引。每收到一项结果，编排器先追加写入文件，再提交其索引。重启后按已保存的接收顺序校验并重放结果，缺失或校验失败的项会重新计算。可在作业的 `checkpoint` 查看 `task_count`、`reused_tasks` 和 `completed_tasks`。
- 调度期间遇到磁盘空间不足或 SQLite 暂时无法写入，`checkpoint.phase` 会显示 `waiting_for_storage`。编排器会等待并重试，此时后续作业也会等待。请释放磁盘空间，保留状态目录。取消或调序请求若写入失败，请在存储恢复后重试。
- 使用 `--target local` 时，启动会检查保留期内已发布文件的大小，对完成后修改过的文件额外校验 SHA-256。文件缺失、长度异常或校验失败时，作业会重新排队并从逐项检查点重建输出。请用原 `job_id` 获取新结果引用。读取文件时仍会校验内容。
- 适用于允许重复执行的纯计算。每个原始索引只参与一次本轮汇总，但 `run`、`handle_data` / `handle_result` 和 `finalize` 都可能被重新调用。需要固定输出顺序时，请在 `finalize` 中按原始索引排序。
- 请为输入快照、逐项结果和最终输出预留磁盘空间。断电可能丢失最近的提交。这一层依赖本地状态目录、原对象存储和外部引用仍然可用，不提供跨机器副本恢复。

## 长任务的超时设置

`JobQueue.submit()` 的 `submit_timeout_sec` 控制每次远程子任务提交 RPC，默认 60 秒。`result_timeout_sec` 控制子任务连续没有返回结果的时间，默认 600 秒。首批生成、编码和提交完成后开始等待，下载并交付当前批次后，从调用方继续请求下一项时重新计时。下载和调用方处理数据的时间不计入这段等待。直接调用 `TaskPool.imap_unordered()` 时，这两项默认取该调用的 `timeout_sec`。

```python
response = client.submit(
    source=my_job_module,
    job_payload={"fund_list": fund_ids},
    submit_timeout_sec=90,
    result_timeout_sec=1800,
)
job_id = response["job"]["job_id"]
terminal = client.wait_for_terminal(job_id, timeout_sec=None)
```

`wait_for_terminal()` 默认等待 30 秒；传入 `None` 可以一直等到作业结束，单次状态查询仍使用连接的 RPC 超时。调用方等待到期后可用原 `job_id` 再次查询。

无结果超时默认报告失败。对允许重复执行的子任务，可以显式设置 `retry_on_result_timeout=True` 并设置正数 `max_infra_retries`，允许在原任务仍可能运行时重投一次。基础设施故障重试另受 `max_infra_retries` 控制。

`wait_for_results(expected_count=N)` 和 `wait_for_data(expected_count=N)` 收集不足时抛出 `TimeoutError`，已取到的数据可从异常的 `partial_results` 获取。`collect_data(raise_on_error=True)` 中途失败时，异常的 `partial_results` 保留已收集的 `(task_id, data)`，可以在同一会话继续取回其余结果。Service 单次调用使用调用级超时，进程池流式调用按相邻输出之间的空闲时间计时。

### 节点重连

`TaskPool.imap_unordered()` 在批次运行期间刷新可用节点。节点恢复或增加时，后续空出的提交名额会分配给可用节点，已分派且正常执行的任务继续留在原节点。指定 `node_instance_ids` 会固定到具体实例，需要跟随同名节点重启时可使用 `node_ids`。

- 网络短暂中断时，客户端会继续探测原实例。全部节点暂不可用时，任务池在 `result_timeout_sec` 的等待预算内等待重连，保留已接受任务的结果游标。可用节点不足时，后台尝试补充节点的间隔为 5 秒，全部离线时为 1 秒。实际恢复时间还取决于故障检测、重新注册、创建工作进程和同步全局变量。
- 新实例无法领取旧池的结果。`imap_unordered()` 会按 `max_infra_retries` 的限制重投缺失项，任务可能重复执行。手动 `submit_payloads()` 的任务在确认旧实例丢失后返回 `NodeInstanceLost`，由调用方决定是否重提。
- `JobQueue.get_job_status()` 返回的 `job.checkpoint` 在运行时提供 `active_nodes` 和 `target_nodes`。全部节点不可用时，`phase` 显示 `reconnecting`。直接使用任务池时可开启 `progress=True` 查看重连提示。

### 断线恢复与取消

提交长作业时，可以给 `JobQueue.submit(job_id=..., source=...)` 指定业务唯一 ID。只要编排器仍保留这条记录，同一客户端使用相同凭据和参数重试会返回原作业。重复 ID 的所有者或内容冲突时会拒绝提交。取消运行中的作业后，用原 ID 查询终态。取消请求由调度线程在提交和轮询之间处理，已经执行的业务操作可能已产生副作用。

新版 TaskPool 与节点配合使用时，节点会在内存中保留一批待确认结果。拉取响应丢失后，客户端可以使用同一游标重取。提前退出 `iter_results()` 后，可以在同一会话继续收集剩余结果。节点或客户端进程重启会清空各自的内存状态。

TaskPool 下载结果遇到超时或连接中断时，会用原引用自动重试一次。若仍失败，可在同一会话再次调用 `collect_data()`，或用 `collect_results()` 取回原始结果。`wait_for_data()` 因下载失败抛出异常时，已成功收集的数据保存在 `partial_results` 中。

节点接收任务时会预留结果队列位置。结果积压达到每个池 20,000 条的默认上限时，新任务会收到 `ERROR_CODE_QUEUE_FULL`。使用 `submit_payloads()` 时可先收集已接受任务的结果，再提交被拒绝的部分。若收到 `acceptance unknown`，表示提交应答在传输中丢失，原任务可能已开始执行。

## 当前架构

当前默认部署形态：

1. `ControlPlane = InfoCenter + Gateway`，对外 `HTTP + JSON`
2. `NodeControl`，对外 `HTTP`
3. 服务实例数据面，节点内 `HTTP + JSON`

可以把这三层关系理解成：

1. `uvicorn/gunicorn`
   - 对外轻网络入口层
2. `Service Mode`
   - 常驻服务会话层
3. `JobQueue Mode`
   - 大任务排队与单活调度层
4. `TaskPool / Task Mode`
   - 批量任务执行会话层

## Payload 序列化边界

当前运行时数据流只额外支持很窄的一组 Python 类型：

1. `pandas.DataFrame`
2. `pandas.Series`
3. `numpy.ndarray`

其中：

1. `HTTP` 调服务时，底层仍然是 `JSON`
2. 框架会把上面 3 种类型自动转成简单 JSON 结构
3. 复杂对象不会自动兼容，直接报错
4. 任务/服务控制面会对这 3 种类型做显式包装与还原
5. `numpy.ndarray` 只接受简单 `dtype`：数值 / bool / 字符串

如果业务参数里有更复杂的 Python 对象，当前建议用户自己先转成普通 JSON 结构，或落到外部存储后只传引用。

## 大文件与缓存

当前 node 侧缓存目录已经按代码与对象分开：

```text
artifact_dir/
  codes/
    <storage_key>/
      artifact.py | pkg/
      deps/
      scopes/
        service/<scope_hash>/
        runtime/<scope_hash>/
      meta.json
  code_index/
    <entry_module>__<entry_callable>__<short_code>.meta.json
    <entry_module>__<entry_callable>__<short_code> -> ../codes/<storage_key>
  objects/
    <sha_prefix>/<object_sha>.<fmt>
    meta/<object_sha>.json
    segments/
    materialized/
```

结果说明：

1. `codes/<storage_key>/`
   - 一套代码的实际缓存目录
   - 目录名是稳定存储键，不直接暴露长 `code_version`
   - 包含代码本体、补装依赖、managed globals scope 状态与 `meta.json`
2. `code_index/`
   - 人类可读索引目录
   - 每个条目都用 `entry_module + entry_callable + 短 code 标识` 命名
   - 索引名本体是一个可直接打开的链接，指向真实 `codes/<storage_key>/`
   - 同名 `.meta.json` 会记录 `code_version`、真实目录、artifact path 等辅助信息
3. `objects/`
   - 大对象与大结果缓存
   - `meta/<object_sha>.json` 里记录 `created_at`、`last_at` 与存储后端
   - 较大的结果可能会复用 `segments/` 做分段落盘

如果你想找某份缓存代码，优先看索引而不是直接进 `codes/`：

```bash
pycloudctl cache-list
pycloudctl cache-list --match calc_asset_ratio
open code_cache/code_index/<entry_module>__<entry_callable>__<short_code>
```

### 结果返回机制

TaskPool / Service 两条执行链路的结果返回当前是自动分流的：

1. 小结果
   - 直接 inline 回传
2. 大结果 / 文件结果 / `DataFrame` / `ndarray`
   - 落到 node 本地 `objects/`
   - 返回 `DataRef`

高层 Python API 会自动帮你下载并还原 `DataRef` 指向的大结果。收到文件类型的 `Path` 时，本地调用也会拿到独立副本。可以安全地修改副本，用完后请调用 `path.unlink(missing_ok=True)` 或将文件移到需要保存的位置。

如果提前结束 `imap_unordered()`，请关闭迭代器（例如使用 `contextlib.closing`）。在同一个 `TaskPool` 里调用 `collect_data()` 可以继续获取尚未交付的结果，包括下载失败的成功任务。已交付的数据不会再次返回。这些待取回执仅保存在当前会话内。

如果你明确知道结果会很大，建议业务侧主动返回“小摘要 + 对象引用”，不要依赖超大 inline 返回。

JobQueue 的大结果详情也走文件传输。默认的 `get_job_status(..., include_details=True)` 和 `wait_for_terminal()` 会按原有结构还原结果。需要控制客户端内存时，可以只获取引用，然后按需下载各个结果文件。

```python
job = client.wait_for_terminal(job_id, timeout_sec=None, materialize_results=False)["job"]
for index, ref in enumerate(job.get("result_chunks", [])):
    client.fetch_job_result(ref, target_path=f"results-{index}.{ref.format}")
if job.get("final_result_ref"):
    final = job["final_result_ref"]
    client.fetch_job_result(final, target_path=f"final.{final.format}")
```

`result_chunks` 按接收顺序排列，`job["results"]` 包含最后一批仍然内联的记录。没有自定义聚合逻辑时，`final_result_from_rows` 表示可从这些记录重建默认汇总。含有嵌套表格、数组的溢出结果使用 `resultbundle` 文件；下载为业务对象时由客户端自动还原。调用方指定的文件在长度和可用的 SHA-256 摘要校验通过后发布。

如果多个作业共用同一输入引用，在最后一个使用者开始释放引用后，新的提交需要重新暂存输入并使用新的 `ref_id`。

### GC 约定

当前推荐使用离线命令做 GC，而不是把 GC 挂进常驻服务进程：

```bash
pycloudctl cache-list --match demo
pycloudctl gc --dry-run
pycloudctl gc --scope codes --older-than-hours 168
pycloudctl gc --scope objects --older-than-hours 168
pycloudctl gc --scope all --older-than-hours 168
```

说明：

1. 如果 `runtime-root` 下检测到本地受管 `controlplane/node` 进程仍在运行，`gc` 默认会拒绝执行破坏性删除
2. 这种情况下先停进程，再跑 `gc`
3. `--dry-run` 允许在线查看候选项
4. 只有明确知道风险时才用 `--force`

当前规则：

1. `codes`
   - 按 `codes/<storage_key>/meta.json` 的 `last_at`
   - 超过阈值就删整个 code scope
2. `objects`
   - 保留本地仍有固定引用的对象和当前 globals 版本使用的对象
   - 指定 `--target` 时也保留注册中心的活跃引用。查询失败或结果可能被截断时停止回收
   - 其他对象按 `last_at` 超时删除
   - 压缩时先分块校验并写入新分段，再逐个切换元数据。中断后可重新运行 GC。压缩期间需要额外磁盘空间来保存新分段
3. `all`
   - 先回收 `codes`
   - 再基于剩余 code scope 扫描当前 globals 引用
   - 最后回收 `objects`

职责划分：

1. `InfoCenter`
   - 节点注册与心跳
   - 节点与服务路由事实查询
   - 暴露节点 `python_version`
   - 轻量运维页面 `/ops`
2. `Gateway`
   - 对外服务调用入口
   - `service_name -> route` 缓存与失败切换
3. `NodeControl`
   - 代码上传
   - task pool 执行
   - 服务模式生命周期管理

## 当前协议边界

### 服务模式

1. 对外推荐入口：`ControlPlane Gateway HTTP + JSON`
2. 节点管理面：`NodeControl HTTP`
3. 节点内服务执行：`POST /svc/{service_id}/call/{method}`

### 任务模式

1. 高频任务链路走 `NodeControl HTTP`
2. `InfoCenter` 只提供节点事实，不代理任务
3. `Gateway` 不代理任务

## 顶层 Python API

V1 顶层公开面只保留：

```python
from pycloud_parallel import (
    Service,
    TaskPool,
    JobQueue,
    DataRef,
    export,
)
```

语义：

1. `Service`
   - 服务产品入口：`deploy(...)` 动态部署、`connect(...)` 连接已有服务、`startup(...)` 启动时挂载固定 module
2. `TaskPool`
   - 批量任务执行会话，对应专属任务池
3. `JobQueue`
   - 排队与单活编排入口
4. `DataRef`
   - 唯一公开的大对象引用类型
5. `export`
   - 模块 / package 部署时的导出装饰器

启动时固定服务走 `Service.startup(...)`：

```python
from pycloud_parallel import Service

node = Service.startup(
    service_name="calc",
    entry_module="my_package.calc_service",
    bind="0.0.0.0:18080",
)

node.join()
```

这条路径和 `Service.deploy(...)` 的动态部署不同：`Service.startup(...)` 只在当前进程启动时挂载固定 module，不接受运行期动态部署；需要动态部署能力时使用普通 `NodeControl` 节点。
如果启动脚本退出，startup service 也会随进程关闭；长驻服务应调用 `node.join()` 或用自己的主循环保持进程运行。

V1 不再提供本地单机并行入口；并行计算统一走 `TaskPool`、`Service` 或 `JobQueue`。

如果你需要更底层的控制面类，请从 `pycloud_parallel.controlplane` 导入。

## 快速开始

### 1. 启动控制面和节点

安装后的全局命令（推荐）：

```bash
pycloudctl start
pycloudctl dev-start --nodes 2
pycloudctl start-controlplane
pycloudctl start-infocenter
pycloudctl start-gateway --target 127.0.0.1:50051
pycloudctl start-job-orchestrator --target 127.0.0.1:50051
pycloudctl start-node --node-id node-1 --target 127.0.0.1:50051
pycloudctl start-node --node-id node-1 --bind 127.0.0.1:50061 --service-http-bind 127.0.0.1:18081 --target 127.0.0.1:50051
pycloudctl status
pycloudctl doctor
pycloudctl stop-node node-1
```

`start` 只启动 `controlplane + job-orchestrator`。需要本地节点时用 `dev-start`：

```bash
pycloudctl \
  --runtime-root /tmp/pycloud-dev \
  --controlplane-port 51051 \
  --job-orchestrator-port 51053 \
  start

pycloudctl dev-start \
  --nodes 2 \
  --node-control-port 51061 \
  --node-service-http-port 18181 \
  --node-worker-capacity 4
```

不要写成：

```bash
pycloudctl start --runtime-root /tmp/pycloud-dev
```

更完整的命令说明、目录规则、日志位置、GC 和示例见：

- [docs/PYCLOUDCTL_USAGE.md](docs/PYCLOUDCTL_USAGE.md)

`pycloudctl start` 会把独立 `job-orchestrator` 一起拉起，方便直接走 `gateway -> job-orchestrator -> TaskPool` 这条任务链路，但不会启动 node。

如果你要单独起 `infocenter`、`gateway(http)`、`job-orchestrator`、node control 或独立 `controlplane`，现在也可以直接用上面的 `pycloudctl start-*` 子命令；更底层的 `pycloud-control` 示例见这份文档里的“单独起各角色”一节。

如果升级后怀疑旧服务没停掉，先看：

```bash
pycloudctl doctor
pycloudctl stopall --scan-ports
```

macOS / Linux:

```bash
./scripts/start_services.sh start
./scripts/start_services.sh status
```

Windows `cmd`:

```bat
scripts\start_services.bat start
scripts\start_services.bat status
```

默认端口：

1. `ControlPlane`: `<auto-detected-local-ip>:50051`
2. dev `node-1` control HTTP: `<auto-detected-local-ip>:50061`
3. dev `node-2` control HTTP: `<auto-detected-local-ip>:50062`
4. `node-1 service HTTP`: `<auto-detected-local-ip>:18081`
5. `node-2 service HTTP`: `<auto-detected-local-ip>:18082`

默认情况下，`pycloudctl start` 不再把这些地址固定成 `127.0.0.1`，而是自动探测本机可达 IP。
如果你就是想强制只监听回环地址，请显式传：

```bash
pycloudctl \
  --controlplane-host 127.0.0.1 \
  start
```

现在也可以直接用更短的写法：

```bash
pycloudctl --local start
```

如果你想直接看到主进程报错和更详细日志，可以加：

```bash
pycloudctl start --debug
pycloudctl --local start --debug
```

说明：

1. `--debug` 只影响主进程启动方式和日志级别
2. 主进程会用 `DEBUG` 日志级别启动
3. 主进程的 stdout/stderr 会直连当前控制台/窗口，方便直接看报错
4. `--local` 和 `--debug` 可以同时生效
5. 默认行为不变；只有显式加 `--debug` 才开启

### 2. 服务模式

```python
from pycloud_parallel import Service

import my_service_module

group = Service.deploy(
    target="127.0.0.1:50051",
    service_name="square-service",
    source=my_service_module,
    runtime="py3",
    node_count=1,
)

print(group.square.sync(x=7))
# group.join() 适合 owner 长驻
# 重新部署同名服务且代码变化时，需先结束旧服务
# 同一台机器上，同一个 owner_client_id + service_name 只允许一个活跃 deployservice

# 如果你希望显式切换调度 profile：
# print(group.square.with_options(strategy="service_latency_first").sync(x=7))
```

如果你连接的是已经部署好的服务，也可以直接做轻量批量 RPC：

```python
svc = Service.connect(
    target="127.0.0.1:50051",
    service_name="square-service",
    route="gateway",
)

print(svc.square.map([1, 2, 3], arg_name="x"))
for index, result in svc.square.unordered([{"x": 1}, {"x": 2}, {"x": 3}], max_in_flight=3):
    print(index, result)

# async 场景请显式使用 amap(...) / aunordered(...)
# results = await svc.square.amap([1, 2, 3], arg_name="x")
# async for index, result in svc.square.aunordered([{"x": 1}, {"x": 2}], max_in_flight=2):
#     ...

# 需要完整错误信息时，使用 iter_items / collect_items
# for item in svc.square.iter_items([{"x": 1}, {"x": 2}], max_in_flight=2):
#     print(item.index, item.ok, item.result, item.error_message)
```

这只是 service RPC 的批量辅助能力，不会引入 `TaskPool` 的 `task_id / result cursor / cancel_job` 语义。

默认推荐直接传模块对象 `source=my_service_module`。
如果你的代码依赖节点上未预装的包，或你需要更细的打包/导出控制，再使用 `Artifact` / `ArtifactDeps`：

```python
from pycloud_parallel.artifact import Artifact, ArtifactDeps

group = Service.deploy(
    target="127.0.0.1:50051",
    service_name="dep-service",
    artifact=Artifact.from_paths(
        "./service_src",
        entry_module="viewer",
    ),
    runtime="py3",
    deps=ArtifactDeps.allow_install([
        "./third_party/my_local_pkg",
        "orjson==3.10.18",
    ]),
)
```

如果你直接传真实模块对象：

```python
import my_service_module
from pycloud_parallel import Service

group = Service.deploy(
    target="127.0.0.1:50051",
    source=my_service_module,
    runtime="py3",
)
```

当前自动打包边界：

1. 自动打包只收 `.py / .pyd / .so`
2. 依赖分析直接基于“已加载 module object + 真实文件”
3. 非 Python 资源文件不会自动带上

如果你必须一起带 `.csv / .json` 等资源：

1. 模块对象部署时优先用 `resource_paths=[...]`
2. 多文件/目录场景使用 `Artifact.from_paths(...)`
3. 预构建归档场景使用 `Artifact.from_bytes(...)` 并显式声明入口

完整说明见 [MODULE_DEPLOY_GUIDE.md](docs/MODULE_DEPLOY_GUIDE.md)。

### 3. 任务模式

```python
from pycloud_parallel import TaskPool

import my_task_module

with TaskPool.open(
    target="127.0.0.1:50051",
    job_id="demo-job",
    source=my_task_module,
    runtime="py3",
) as pool:
    print(pool.status().alive)
    # 详细分节点状态再看 pool.status_map()
    resp = pool.submit_payloads([{"value": 7}])
    results = pool.wait_for_data(expected_count=len(resp.accepted), timeout_sec=10.0)
    print(results)

    task_id = pool.run(value=11)
    print(task_id)

    result = pool.run.sync(value=12)
    print(result)

    items = pool.collect_data(max_count=1, timeout_sec=10.0)
    print(items)

    for index, data in pool.imap_unordered(
        [{"value": 20}, {"value": 21}],
        max_in_flight=2,
        receive_batch=1,
        result_timeout_sec=10.0,
    ):
        print(index, data)
```

说明：

1. `TaskPool` 当前只暴露一个任务入口，也就是 artifact 的 `entry_callable`
2. `pool.methods` 会返回这个单一方法名
3. 如果你手动传 `task_method=...`，它现在会做严格校验；方法名不匹配会直接报错，不再静默回退

说明：

1. 如果子任务返回 `DataFrame / Series / ndarray`，框架会先尝试 inline 返回；只有超过 `PYCLOUD_INLINE_RESULT_HARD_LIMIT_BYTES` 才会落到 node 本地对象目录并返回 `DataRef`。
2. 如果你希望更大的 `DataFrame / Series / ndarray` 继续走 inline，可以调大 `PYCLOUD_INLINE_RESULT_HARD_LIMIT_BYTES`。
3. 在 Windows 上一次性并发提交很多这类大结果任务时，一旦开始走结果落盘，文件系统更容易出现瞬时 `PermissionError(13)`。
4. 这类场景更推荐 `imap_unordered(...)` 或显式限制并发，例如把 `max_in_flight` 控制在 `8~32`，而不是一次性同时打满几十个任务。

如果你希望先排队，再由调度器自动创建专属 pool，使用 `JobQueue`。

常见高层入口：

1. `submit(source=...)`
2. `get_job_status(...)`
3. `wait_for_terminal(...)`

job module 约定：

1. `run(payload...)`
   - 必选，子任务入口
2. `task_generator(...)`
   - 必选
   - 返回 `list[dict]` 或 payload 迭代器
3. `update_globals(...)`
   - 可选
   - 只负责在 job-orch 端生成共享数据 `dict`
4. `handle_result(index, result, state=..., ...)` / `handle_data(...)`
   - 可选，增量聚合结果
5. `finalize(state=..., ...)`
   - 可选，生成最终 `final_result`
6. `apply_managed_globals(values, **context)`
   - 可选
   - 在 node/worker 端运行
   - 负责决定共享数据怎么作用到 runtime
   - 返回 `None` 时不做默认 raw assign
   - 返回 `dict` 时再把这个 dict 写回入口模块 A 的 globals

说明：

1. `job_payload` 是可选 `dict`
2. `submit(source=my_job_module, ...)` 会自动发现并绑定 `task_generator`
3. `handle_result` / `handle_data` / `finalize` / `update_globals` 都是可选，发现到才会写进 payload
4. `apply_managed_globals` 不需要通过 payload 传，worker 固定按约定名在入口模块 A 里查找
5. 你也可以显式传 `update_globals=...`，支持 `dict`、callable 名称字符串，或 callable 对象
6. 直接传模块对象时，会自动打包该模块及其本地 Python 依赖
7. 如果 job 依赖非 Python 资源文件，请预先自行构建归档后再上传

本地调试自动打包结果：

```bash
python scripts/debug_package_module.py calc_asset_ratio_job_module
```

### 4. Gateway 调用

```python
from pycloud_parallel import Service

client = Service.connect(
    target="127.0.0.1:50051",
    service_name="square-service",
    route="gateway",
)
print(client.square.sync(x=9))
```

### 5. 本地并行

V1 删除旧的本地 `foreach/parallel_for` 辅助入口；请使用 `TaskPool`、`Service` 或 `JobQueue`。

## 服务模式说明

服务模式已经收敛为“模块 + 多函数导出”：

1. 上传支持 `py / tar.gz / zip / whl`
2. 注册时传 `entry_module + export_spec`
3. 导出模式支持：`decorator / explicit / all / single`
4. 推荐默认：`decorator + export`
5. 对外按 `service_name + method` 调用
6. owner 权限依赖 `service_token`

当前推荐调用路径：

1. owner：`Service.deploy(...)`
2. caller：`Service.connect(..., route="gateway")`
3. 调试直连：`Service.connect(..., route="discovery")`

## 任务模式说明

任务模式当前已经收敛为：

1. `TaskPool`
   - 原生专属任务池会话
   - pool 自己保活、提交、拉结果、取消和关闭
2. `JobQueueMode`
   - 大任务排队与单活调度
   - job 排到后，再自动创建 `TaskPool`

## Python Runtime 约束

`runtime` 当前表示 Python 版本约束，不是任意标签。

支持的写法：

1. `py3`
2. `py3.11`
3. `>=py3.11`
4. `<=py3.11`
5. `>py3.11`
6. `<py3.11`

当前行为：

1. `InfoCenter` 会暴露节点 `python_version`
2. 服务部署和任务选点会先按 `runtime` 过滤节点
3. 节点侧在上传代码和创建服务时会再做一次本地校验

建议：

1. 通用示例默认使用 `runtime="py3"`
2. 只有明确依赖某个次版本时，再使用精确版本或比较表达式

## 依赖补装策略

当前策略刻意保持保守：

1. 默认不自动安装任何缺失模块
2. 只有调用方显式传 `deps=ArtifactDeps.allow_install(...)` 才允许节点补装
3. 节点不会猜测 `import 名 -> pip 包名`
4. 白名单会安装到 `code_cache/codes/<sha>/deps`
5. 同一个 `code_version` 如果使用不同的依赖策略，会直接拒绝，避免缓存语义混乱

## Web 控制台

打开 InfoCenter 或 ControlPlane 的 `/ops` 页面。首页汇总在线节点、运行中的服务、任务池及排队作业，点击对应卡片切换列表。

- 节点页可按名称、地址或标签搜索。筛选“需关注”可查看离线、暂停调度或正在排空的节点。点击“管理”可查看诊断信息、维护标签和备注、调整调度状态。
- 作业队列展示当前执行阶段、已完成任务数、在线与目标节点数，以及断点恢复时复用的结果数。排队总数按在线编排器上报的统计计算，列表仅展示上报的部分记录。
- 默认每 5 秒刷新，可切换至 15 秒、30 秒或暂停。页面在后台或打开详情时暂停自动刷新。刷新失败会保留上次快照。右上角可以切换明暗主题或查看原始数据接口。

## 运维接口

当前 `ControlPlane` 端口同时提供：

1. `POST /nodes/register`
2. `POST /nodes/heartbeat`
3. `GET /nodes`
4. `GET /services/routes`
5. `GET /ops`
6. `POST /svc/{service_name}/call/{method}`
7. `GET /svc/{service_name}/methods`
8. `GET /svc/{service_name}/status`

节点运维：

1. `POST /ops/nodes/{node_instance_id}/cordon`
2. `POST /ops/nodes/{node_instance_id}/uncordon`
3. `POST /ops/nodes/{node_instance_id}/drain`
4. `POST /ops/nodes/{node_instance_id}/undrain`

这里的路径参数语义是 `node_instance_id`，不是可重复展示名 `node_id`。

## 推荐阅读顺序

1. [快速开始](docs/QUICK_START.md)
2. [架构总览](docs/ARCHITECTURE_OVERVIEW.md)
3. [任务模式](docs/TASK_MODE.md)
4. [Service](docs/SERVICE_GUIDE.md)
5. [Gateway 客户端指南](docs/SERVICE_GATEWAY_GUIDE.md)
6. [InfoCenter HTTP](docs/INFOCENTER_HTTP.md)
7. [Runtime 参数说明](docs/RUNTIME_PARAMETER_ANALYSIS.md)
