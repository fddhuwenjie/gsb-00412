# TaskProcessor 全链路分析

入口：[processor.rs](../backend/src/task/processor.rs) 的 `TaskProcessor::process`。本文所有结论均来自实际代码，引用的文件与符号均在文末"实际查看的文件"中列出；README / project_design 中的描述未作为事实依据。

## 1. 调用链总览

```
main.rs::run
 └─ MqConsumer::run (mq/consumer.rs:46)
     └─ connect_and_consume → consume_loop (consumer.rs:161)
         └─ JoinSet::spawn (consumer.rs:210)   // 取得任务许可后，每条 delivery 一个异步任务
             └─ TaskProcessor::process (task/processor.rs:41)
                 ├─ MongoRepo::find_script_by_task_id (db/mongo.rs:40)
                 ├─ scene::process_scene (task/scene.rs:25)        // 逐场串行
                 │   ├─ LlmClient::generate — video_prompt         // 失败即整任务失败
                 │   ├─ LlmClient::generate — multi_view_prompt    // 失败即整任务失败
                 │   └─ storyboard::process_storyboard (task/storyboard.rs:22)  // 逐分镜串行
                 │       └─ LlmClient::generate × PromptType::storyboard_sequence()
                 ├─ MySqlRepo::batch_insert_prompts (db/mysql.rs:31)  // 单事务、分块 INSERT
                 └─ MqProducer::publish_completion (mq/producer.rs:45)
             └─ basic_ack / basic_nack(requeue=false) (consumer.rs:217 / 223)
```

`TaskMessage` 仅含 `task_id: i64`（[script.rs](../backend/src/model/script.rs) `TaskMessage`），生产端与完成通知使用同一个消息结构。

## 2. 时序图：从投递到 ACK/NACK 的完整路径

```mermaid
sequenceDiagram
    autonumber
    participant BR as RabbitMQ Broker
    participant C as MqConsumer.consume_loop
    participant SEM as task_semaphore
    participant P as TaskProcessor.process
    participant MG as MongoRepo
    participant SC as scene/storyboard
    participant LLM as LlmClient.generate
    participant LS as llm_semaphore
    participant DB as MySqlRepo
    participant PR as MqProducer

    BR->>C: delivery(media_task_in, no_ack=false)
    C->>C: serde_json::from_slice::<TaskMessage>
    Note over C: 反序列化失败 → basic_nack(requeue=false)，continue
    C->>SEM: acquire_owned()（阻塞，consumer.rs:193）
    SEM-->>C: permit
    C->>P: JoinSet::spawn(process(msg))
    P->>MG: find_script_by_task_id(task_id)
    MG-->>P: ScriptDocument（未找到→TaskFailed）
    loop 每个 scene（串行）
        P->>SC: process_scene
        SC->>LLM: generate(video_prompt)
        LLM->>LS: acquire()（整个重试期间持有）
        LLM-->>SC: Ok/Err（Err → 整个 process 返回 Err）
        SC->>LLM: generate(multi_view_prompt)（依赖 video_prompt 内容）
        LLM-->>SC: Ok/Err（Err → 整个 process 返回 Err）
        loop 每个 storyboard（串行）
            SC->>LLM: generate(text_to_image → spatial_composition_drawing<br/>→ fusion_image → sound_effect → special_effect)
            LLM-->>SC: 首个失败即短路，仅记 failed 行，skipped 不落库
        end
    end
    P->>DB: batch_insert_prompts(all_prompts)（单事务，100/块）
    DB-->>P: commit / Err(回滚)
    P->>PR: publish_completion(task_id)（delivery_mode=2 持久消息）
    PR-->>P: Ok/Err
    P-->>C: Ok(()) / Err(e)
    alt Ok
        C->>BR: basic_ack(tag)
        Note over C,BR: ACK 失败仅记日志，不重试（consumer.rs:217-219）
    else Err
        C->>BR: basic_nack(tag, requeue=false)
    end
```

## 3. 依赖图：七类提示词的生成顺序与数据依赖

```mermaid
graph TD
    SD[scene.description] --> VP[video_prompt<br/>场级]
    SD --> MVP[multi_view_prompt<br/>场级]
    VP -->|内容注入 ctx.video_prompt| MVP
    VP --> T2I[text_to_image<br/>分镜级]
    MVP --> T2I
    SB[storyboard.content] --> T2I
    VP --> SCD[spatial_composition_drawing]
    MVP --> SCD
    SB --> SCD
    T2I -->|previous_prompts 注入| SCD
    VP --> FI[fusion_image]
    MVP --> FI
    SB --> FI
    T2I -->|previous_prompts 注入| FI
    SCD -->|previous_prompts 注入| FI
    VP --> SE[sound_effect]
    SB --> SE
    VP --> SF[special_effect]
    SB --> SF
```

顺序来源：

- 场级固定顺序：`video_prompt` → `multi_view_prompt`，由 [scene.rs](../backend/src/task/scene.rs) Stage 1/Stage 2 的顺序代码保证；`multi_view_prompt` 的 `PromptContext.video_prompt` 显式携带上一阶段结果（scene.rs:77）。
- 分镜级固定顺序：`PromptType::storyboard_sequence()`（[prompt.rs](../backend/src/model/prompt.rs) `storyboard_sequence`）= `text_to_image → spatial_composition_drawing → fusion_image → sound_effect → special_effect`，由 [storyboard.rs](../backend/src/task/storyboard.rs) `process_storyboard` 按序遍历。
- 上下文注入：`build_system_prompt`（[types.rs](../backend/src/llm/types.rs) `PromptContext::build_system_prompt`）决定依赖：
  - `spatial_composition_drawing` 通过 `get_previous(TextToImage)` 读取同分镜已生成内容；
  - `fusion_image` 通过 `get_previous(TextToImage)` + `get_previous(SpatialCompositionDrawing)`；
  - `sound_effect` / `special_effect` 只使用 `video_prompt` + `storyboard_content`，不依赖 `previous_prompts`。
- 注意：`PromptContext.scene_description` 在场级提示词模板中被使用，但分镜级模板（text_to_image 等）实际只插入了 `video_prompt / multi_view_prompt / storyboard_content / previous_prompts`，`scene_description` 虽被填充却未出现在分镜级模板字符串中（types.rs:277-346）。

### 跳过规则（真实行为）

- 场级失败：无"跳过"，直接 `?` 向上传播（scene.rs:48-54、82-88），整个任务失败，后续场、后续分镜全部不执行。
- 分镜级失败：`process_storyboard` 在首个失败处 `break`（storyboard.rs:112）：
  - 已成功的提示词保留在 `prompts` 中（后续会落库，status=0）；
  - 失败的那一类写入一条 `MediaPrompt::failed`（status=1，storyboard.rs:86-96）；
  - 序列中剩余的提示词**只打 warn 日志"Skipped due to prior failure"，不产生任何 `MediaPrompt` 记录**（storyboard.rs:100-110），即 skipped 不落库；
  - `has_error=true` 仅累加进 `failed_storyboards` 计数，不影响任务最终成功（processor.rs:67）。
- LLM 返回空 content：仅 warn，仍按成功处理（client.rs:83-91），会以空字符串成功行落库。

## 4. 两级并发限制与背压

两个信号量在 [main.rs](../backend/src/main.rs) 创建：`task_semaphore = Semaphore::new(concurrency.max_tasks)`（main.rs:56，config.yaml 为 5）、`llm_semaphore = Semaphore::new(concurrency.max_llm_requests)`（main.rs:57，config.yaml 为 10）。

- **任务级**：`consume_loop` 在收到 delivery 后、spawn 之前执行 `task_semaphore.acquire_owned()`（consumer.rs:193）。这一等待发生在 `tokio::select!` 之外，因此：
  - 许可耗尽时**消费主循环阻塞在 acquire 上**，不再 poll `consumer.next()`，新消息读取暂停；
  - **等待许可期间，该条消息已由消费者持有（已投递、未确认）但尚未创建处理任务**；
  - **此期间停机信号无法被主循环响应**——只有当某个在途任务结束释放许可、acquire 返回后，该消息仍会被 spawn 为处理任务正常执行，主循环在**下一轮** select 中才观察到 shutdown 并退出取消息阶段，随后等待 JoinSet 中全部在途任务结束（consumer.rs:246-252）。
  配合 `basic_qos(prefetch_count=10)`（consumer.rs:98），Broker 最多推送 prefetch 条未确认消息；在飞任务（未 ACK/NACK）天然占用 prefetch 额度，形成 Broker → 消费者的背压。
- **LLM 级**：`LlmClient::generate` 进入即 `semaphore.acquire()`（client.rs:52-56），`_permit` 在整个函数作用域持有——**包括全部重试与指数退避 sleep（client.rs:64-73）**。退避期间许可不释放，下游 LLM 抖动时会放大占坑时长。
- 背压传导路径：LLM 慢 → 单任务耗时拉长 → task_semaphore 许可长期占用 → consume_loop 停止取消息 → prefetch 占满 → Broker 停止推送。由于每个任务内部场/分镜/提示词全部串行，一个任务同一时刻最多占 1 个 LLM 许可；当 `max_tasks(5) < max_llm_requests(10)` 时 LLM 信号量实际上不会成为瓶颈（本配置下任务级先饱和）。LLM 级限制只有在 `max_tasks > max_llm_requests` 时才真正起作用。
- MySQL 池 `max_connections=20`（config.yaml），批量写入为单事务逐块执行，每个任务写入期间只占 1 个连接，不是主要瓶颈。

## 5. 失败点矩阵

Broker 处置前提：队列声明未带任何 DLX/死信参数（consumer.rs:101-110 `FieldTable::default()`），`basic_nack` 一律 `requeue: false`（consumer.rs:185、223-226）。因此 NACK 后消息被 Broker 直接丢弃（除非队列在代码之外预先绑定了 DLX——无法从代码确认）。

| # | 失败点 | 触发位置 | 当时已生成/已写入的数据 | 是否产生下游消息 | Broker 最终处置 | 再次投递后的结果 | 幂等保障 |
|---|--------|----------|--------------------------|------------------|------------------|--------------------|-----------|
| F1 | 场级失败（video_prompt / multi_view_prompt 重试耗尽或 4xx） | scene.rs:48 / 82，`?` 传播 | 仅内存中有前序场/前序分镜的 prompts；**MySQL 零写入**（写入在 Step 3 才发生） | 无 | NACK(requeue=false) → 丢弃 | 不会再次投递；任务永久丢失，已生成内容全部丢弃 | 无（也无需，因无任何写入） |
| F2 | 分镜中途失败（如 fusion_image 失败） | storyboard.rs:75-113 | 同分镜已成功提示词 + 1 条 failed 行将进入 all_prompts；skipped 类无记录 | 有（任务仍返回 Ok，processor.rs:103） | ACK | 正常投递下不重演；若因 ACK 失败/崩溃重演则整任务重跑 | **无**：重演时重复 INSERT（见 F5） |
| F3 | Mongo 查询失败 / script 无 scenes | processor.rs:46 / 48-52 | 无 | 无 | NACK(requeue=false) → 丢弃 | 不再投递；若是瞬时 Mongo 故障，任务被误判为终态失败 | 无 |
| F4 | MySQL 批量写入失败 | mysql.rs:31-92（任一块失败 → 事务回滚） | LLM 结果全部在内存，事务回滚 → **MySQL 零写入**（单事务保证） | 无 | NACK(requeue=false) → 丢弃 | 不再投递；全部生成结果丢失，任务不再重试 | 事务本身原子，但无重投机制 |
| F5 | 下游发布失败 | processor.rs:88-94 | **MySQL 已提交全部行**（含 failed 行） | 无 | NACK(requeue=false) → 丢弃 | 不再投递；结果已落库但下游永远收不到完成通知，任务在下游视角"丢失" | 无补偿/无重试 |
| F6 | ACK 失败（basic_ack 返回 Err） | consumer.rs:217-219 | MySQL 已提交；下游消息已发布 | **有（1 条）** | 消息保持 unacked；channel/连接断开后 Broker 重新入队并 redeliver | **整任务重跑**：重新查 Mongo、重新调 LLM、再次 batch INSERT → tb_media_prompt 出现重复行；再次 publish → 下游收到重复完成通知 | **无幂等**：INSERT 为普通多行 INSERT（mysql.rs:40-44），schema 无唯一键（schema.sql:24-26 仅有普通索引） |
| F7 | ACK 失败（对称地 NACK 失败） | consumer.rs:227-228 | 取决于失败阶段 | 通常无 | 同 F6，unacked → redeliver | 失败任务被重跑——这是**唯一会重投失败任务的路径**，且与"NACK requeue=false 不重试"的设计意图矛盾 | 无 |
| F8 | 进程崩溃：Mongo 查询后、MySQL 写入前 | 崩溃于 processor.rs Step 2 任意点 | 内存中部分 prompts；MySQL 零写入 | 无 | 连接断开 → unacked 重新入队 → redeliver | 干净重跑，无脏数据 | 天然安全（无写入） |
| F9 | 进程崩溃：MySQL commit 之后、publish 之前 | processor.rs:85→88 之间 | MySQL 已提交全部行 | 无 | unacked → redeliver | 重跑 → **重复 INSERT**；第二次成功后下游收到 1 条通知 | 无 |
| F10 | 进程崩溃：publish 之后、ACK 之前 | processor.rs:94→consumer.rs:217 之间 | MySQL 已提交 | 有（≥1 条） | unacked → redeliver | 重跑 → **重复 INSERT + 重复完成通知** | 无 |
| F11 | 优雅停机 | consumer.rs:166-171、246-252 | — | — | 主循环退出取消息阶段后等待 JoinSet 全部在途任务完成，在飞任务正常 ACK/NACK；**停机信号到达时若主循环正阻塞在 acquire_owned 上，已持有但未创建任务的消息不会立即被响应**——须等许可释放后该消息仍被 spawn 执行，主循环下一轮 select 才观察 shutdown（见 §4） | — | 优雅路径最终无消息丢失，但停机延迟 = 许可等待时长 + 该额外任务的完整处理时长 |

补充：**消息反序列化失败**（consumer.rs:179-189）直接 NACK(requeue=false)，毒消息被丢弃，不重投——这避免了毒消息循环，但也意味着格式演进期间的消息静默丢失。

## 6. 三项最大风险（含可复验时间线）

### R1：MySQL 重复写入（最可能发生）

- 依据：`batch_insert_prompts` 是普通 `INSERT INTO tb_media_prompt ... VALUES (...),(...)`（mysql.rs:40-73），schema 只有 `PRIMARY KEY(id)` 和两个非唯一索引（schema.sql:24-26），没有 `(task_id, scene_index, storyboard_index, prompt_type)` 唯一约束，写入前也无 `DELETE`/`SELECT` 去重。
- 触发链：F6/F9/F10 任一 → redeliver → `TaskProcessor::process` 全量重跑 → 二次 INSERT。
- 可复验时间线：
  1. `docker compose` 起全链路，向 `media_task_in` 投递 `{"task_id":1}`；
  2. 观察日志出现 `Published completion message`（producer.rs:63）后、出现 `ACKing` 前 `kill -9` 消费者进程（构造 F10）；
  3. 重启消费者，等待 redeliver 处理完成；
  4. `SELECT prompt_type, COUNT(*) FROM tb_media_prompt WHERE task_id=1 GROUP BY prompt_type;` → 每类计数为 2。

### R2：任务静默丢失（失败即终态，无死信兜底）

- 依据：所有失败路径统一 `basic_nack(requeue=false)`（consumer.rs:223-226），队列声明无 DLX（consumer.rs:101-110），代码内不存在任何重试队列/死信消费者。瞬时故障（Mongo 抖动 F3、MySQL 抖动 F4、LLM 5xx 重试耗尽 F1）与永久故障同罪被丢弃。
- 后果：F1/F3/F4 任务永远不再处理且无告警出口（仅日志）；F5 更隐蔽——MySQL 有完整结果但下游无通知，**部分结果在数据层面成功、在业务层面丢失**。
- 可复验时间线：
  1. 停掉 MySQL 容器，投递 `{"task_id":2}`；
  2. 日志出现 `MySQL batch insert failed`（processor.rs:83）→ `NACKing (no requeue)`；
  3. 恢复 MySQL，观察：消息不再出现，`media_task_in` 队列深度为 0，`task_id=2` 无数据、无下游消息。

### R3：部分结果被误判为成功

- 依据：分镜级失败只记 `failed_storyboards` 计数，`process` 仍返回 `Ok`（processor.rs:60-103），随后照常 `publish_completion`；完成消息 `TaskMessage{task_id}` 不携带任何"存在失败分镜"的字段（producer.rs:46、script.rs `TaskMessage`）。下游仅凭完成消息无法区分"全部成功"与"N 个分镜失败/部分提示词 skipped"。
- 放大因素：skipped 提示词不落库（storyboard.rs:100-110），下游即使查表也无法区分"该分镜本来没有这类提示词"与"被短路跳过"。
- 可复验时间线：
  1. 用 mock-llm（server/handler.rs `/mock-llm`）或代理让某分镜的 `fusion_image` 返回 500 直至重试耗尽；
  2. 日志确认 `Storyboard prompt failed, short-circuiting` 与 `Skipped due to prior failure`；
  3. 观察 `media_task_out` 仍收到 `{"task_id":...}`；
  4. 查表：`status=1` 仅 1 行（fusion_image），`sound_effect`/`special_effect` 无任何行——与"分镜本就只有 3 类提示词"在表结构上不可区分。

## 7. 实际查看的文件

- backend/src/task/processor.rs（`TaskProcessor::process`）
- backend/src/task/scene.rs（`process_scene`、`SceneResult`）
- backend/src/task/storyboard.rs（`process_storyboard`、`extract_*`）
- backend/src/mq/consumer.rs（`MqConsumer::run` / `connect_and_consume` / `consume_loop` / `reconnect_backoff`）
- backend/src/mq/producer.rs（`MqProducer::connect` / `publish_completion` / `check_publish_queue`）
- backend/src/db/mongo.rs（`MongoRepo::find_script_by_task_id`）
- backend/src/db/mysql.rs（`MySqlRepo::batch_insert_prompts`）
- backend/src/llm/client.rs（`LlmClient::generate` / `do_request` / `build_adapter`）
- backend/src/llm/types.rs（`PromptContext::build_system_prompt`、`OpenAiCompatibleAdapter`、`SimpleTextJsonAdapter`）
- backend/src/model/prompt.rs（`PromptType::storyboard_sequence`、`MediaPrompt::success/failed`、`PromptStatus`）
- backend/src/model/script.rs（`ScriptDocument` / `Scene` / `Storyboard` / `TaskMessage`）
- backend/src/error.rs（`AppError`、`LlmError` 及 retryable 语义）
- backend/src/config.rs（`AppConfig::validate`、并发/重连配置项）
- backend/src/main.rs（信号量创建、组件装配、优雅停机）
- backend/sql/schema.sql（tb_media_prompt 表结构与索引）
- backend/config/config.yaml（prefetch=10、max_tasks=5、max_llm_requests=10、max_retries=3 等取值）
- backend/src/server/handler.rs、state.rs（仅确认 `/mock-llm` 存在，用于验证方案）

## 8. 无法从代码确认的事项

1. `media_task_in` / `media_task_out` 是否在代码之外预先绑定了 DLX 或 TTL——队列声明均为 `FieldTable::default()`，Broker 侧既有配置不可见。
2. 上游（media_task_in 的生产者）是否会重发同一 `task_id`、是否保证唯一投递。
3. 下游消费者对重复完成消息 / 部分失败是否有容忍逻辑（`TaskMessage` 无状态字段，下游行为不在本仓库）。
4. MongoDB `scripts` 集合中 `task_id` 是否唯一（`find_one` 只取第一条，重复文档时行为不确定）。
5. lapin `basic_publish` 的第二次 `.await` 在当前 channel 未显式 `confirm_select` 时的确切语义（是否真正等待 broker confirm 取决于 lapin 版本行为，代码未显式开启 confirms）。
6. `prefetch_count=10` 与 `max_tasks=5` 的相对大小是否为有意设计（prefetch > 并发度会导致最多 5 条消息积压在 consumer 本地等待许可）。
7. **验证限制**：当前分析环境没有 cargo（`which cargo` 返回 not found），因此本文全部结论基于静态代码阅读，**未执行 `cargo check` / `cargo build` 等任何 Rust 编译检查**，也未运行单元或集成测试。

## 9. 最小验证方案

1. **R1 重复写入**：按 §6-R1 时间线执行 `kill -9` 注入，核对 `tb_media_prompt` 行数翻倍。
2. **R2 任务丢失**：停 MySQL → 投递 → 观察 NACK 日志与队列深度归 0 → 恢复后无重投（docker-compose 环境下一条 `docker stop` 即可复现）。
3. **R3 误判成功**：以 `provider=simple_text_json` + `base_url=http://localhost:9999/mock-llm`（main.rs:60-65 的判定条件）起服务，配合脚本 scripts/e2e_full_test.sh 注入分镜级失败，核对 `media_task_out` 仍收到完成消息且 skipped 类型无落库行。
4. **背压验证**：将 `max_tasks=1`、`max_llm_requests=1`、mock-llm 加人为延迟，并发投递 3 条消息，通过日志时间戳验证串行化与 prefetch 积压。
