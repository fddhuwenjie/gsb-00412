# TaskProcessor 消息处理链路深度分析

> 分析基准：以 [processor.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs) 为入口，沿真实调用链静态走读全部生产代码。
> 分析日期：2026-08-26
> 分析范围：RabbitMQ 消费/生产、MongoDB 读取、场景/分镜处理、LLM 重试、MySQL 批量写入、两级并发信号量、七类提示词模型、ACK/NACK 与崩溃恢复。

---

## 1. 模块依赖图

```mermaid
graph TD
    MAIN[main.rs<br/>启动与装配] --> CONSUMER[mq/consumer.rs<br/>MqConsumer]
    MAIN --> PRODUCER[mq/producer.rs<br/>MqProducer]
    MAIN --> MONGO[db/mongo.rs<br/>MongoRepo]
    MAIN --> MYSQL[db/mysql.rs<br/>MySqlRepo]
    MAIN --> LLM[llm/client.rs<br/>LlmClient]
    MAIN --> PROCESSOR[task/processor.rs<br/>TaskProcessor]

    CONSUMER -->|task_semaphore<br/>shutdown_rx<br/>Arc&lt;TaskProcessor&gt;| PROCESSOR
    PROCESSOR --> MONGO
    PROCESSOR --> MYSQL
    PROCESSOR --> LLM
    PROCESSOR --> PRODUCER
    PROCESSOR --> SCENE[task/scene.rs<br/>process_scene]
    SCENE --> STORY[task/storyboard.rs<br/>process_storyboard]
    SCENE --> LLM
    STORY --> LLM

    LLM -->|llm_semaphore| TYPES[llm/types.rs<br/>PromptContext / LlmAdapter]
    TYPES --> PROMPT_MODEL[model/prompt.rs<br/>PromptType / MediaPrompt]
    SCENE --> PROMPT_MODEL
    STORY --> PROMPT_MODEL
    MONGO --> SCRIPT_MODEL[model/script.rs<br/>ScriptDocument / Scene / Storyboard]
    MYSQL --> PROMPT_MODEL
```

**关键事实**：
- [TaskProcessor](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L14-L19) 持有四个依赖的具体类型，不通过 trait 抽象。
- [MqConsumer](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L22-L27) 通过 `Arc<TaskProcessor>` 调用，每个任务在独立的 `tokio::spawn` 中执行（[consumer.rs:210](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L210)）。
- [LlmClient](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L19-L24) 内部持有 `Arc<Semaphore>`，所有并发任务共享同一 LLM 信号量。

---

## 2. 端到端时序图（成功路径）

```mermaid
sequenceDiagram
    autonumber
    participant Broker as RabbitMQ Broker
    participant Consumer as MqConsumer<br/>(consume_loop)
    participant TaskSem as task_semaphore<br/>(max_tasks)
    participant Processor as TaskProcessor<br/>.process()
    participant Mongo as MongoRepo
    participant Scene as scene::process_scene
    participant Story as storyboard::<br/>process_storyboard
    participant LlmSem as llm_semaphore<br/>(max_llm_requests)
    participant LLM as LlmClient<br/>.generate()
    participant MySQL as MySqlRepo
    participant Producer as MqProducer

    Broker->>Consumer: basic_deliver(task_id, tag)
    Consumer->>Consumer: serde_json::from_slice → TaskMessage
    Consumer->>TaskSem: acquire_owned().await
    TaskSem-->>Consumer: Permit
    Consumer->>Consumer: join_set.spawn(async move { ... })

    Note over Consumer,Processor: 在 spawn 的异步任务中
    Consumer->>Processor: process(TaskMessage)
    Processor->>Mongo: find_script_by_task_id(task_id)
    Mongo-->>Processor: ScriptDocument { scenes: [...] }

    loop 每个 Scene（顺序执行）
        Processor->>Scene: process_scene(llm_client, task_id, scene)

        Note over Scene: 场级提示词 1/2
        Scene->>LlmSem: acquire().await
        LlmSem-->>Scene: Permit
        Scene->>LLM: generate(video_prompt_ctx)
        LLM-->>Scene: LlmResult { content, metrics }
        Note over Scene: 释放 LLM permit
        Scene->>Scene: all_prompts.push(MediaPrompt::success(VideoPrompt))

        Note over Scene: 场级提示词 2/2（依赖 video_prompt）
        Scene->>LlmSem: acquire().await
        LlmSem-->>Scene: Permit
        Scene->>LLM: generate(multi_view_prompt_ctx)<br/>携带 video_prompt 内容
        LLM-->>Scene: LlmResult
        Scene->>Scene: all_prompts.push(MediaPrompt::success(MultiViewPrompt))

        loop 每个 Storyboard（顺序执行）
            Scene->>Story: process_storyboard(..., &video_prompt, &multi_view_prompt)
            loop 5 类分镜提示词（顺序）
                Story->>LlmSem: acquire().await
                LlmSem-->>Story: Permit
                Story->>LLM: generate(ctx)
                alt 成功
                    LLM-->>Story: Ok(LlmResult)
                    Story->>Story: prompts.push(success)
                    Story->>Story: previous_prompts.push((pt, content))
                else 失败
                    LLM-->>Story: Err(AppError::Llm)
                    Story->>Story: prompts.push(failed)
                    Note over Story: has_error = true<br/>break（跳过剩余类型）
                end
            end
            Story-->>Scene: StoryboardResult { prompts, has_error }
            Scene->>Scene: all_prompts.extend(prompts)
        end

        Scene-->>Processor: SceneResult { prompts, failed_storyboards }
        Processor->>Processor: all_prompts.extend(scene_result.prompts)
    end

    Processor->>MySQL: batch_insert_prompts(&all_prompts)
    Note over MySQL: BEGIN TX<br/>chunks(100) multi-row INSERT<br/>COMMIT
    MySQL-->>Processor: Ok(())

    Processor->>Producer: publish_completion(task_id)
    Producer->>Broker: basic_publish("", routing_key=media_task_out,<br/>mandatory=false, delivery_mode=2)
    Note over Producer,Broker: 第一次 await：帧写入 channel<br/>第二次 await：lapin 内部 future（非 Broker Confirm）
    Note over Producer,Broker: ⚠ 未调用 confirm_select()，无 Broker 发布确认<br/>⚠ mandatory=false，队列不存在时消息被静默丢弃
    Producer-->>Processor: Ok(())

    Processor-->>Consumer: Ok(())
    Consumer->>Broker: basic_ack(tag)
    Note over Consumer: 释放 task permit（drop _permit）
```

**时序关键点**：
1. 消息反序列化在 spawn **之前**完成（[consumer.rs:179](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L179)），反序列化失败直接 NACK，不获取任务信号量。
2. 任务信号量在 spawn **之前**获取（[consumer.rs:193](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193)），permit 被 move 进 spawn 的任务，任务结束时 drop。**注意**：`acquire_owned().await` 在 `tokio::select!` 已选中 `consumer.next()` 分支之后执行，等待许可期间 `shutdown_rx.changed()` 已被 drop，不监听停机信号（详见第 9 节）。
3. LLM 信号量在每次 HTTP 请求前获取（[client.rs:52-56](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L52-L56)），`_permit` 在 `generate` 函数返回时 drop。
4. 场景和分镜都是**顺序**处理，不是并发（[processor.rs:64](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L64)、[scene.rs:105](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L105)）。
5. 生产者**未启用 publisher confirm**：[producer.rs:21-42](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L21-L42) 的 `connect()` 中没有调用 `channel.confirm_select()`。[producer.rs:50-61](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L50-L61) 的双 `.await?` 不构成 Broker 级发布确认；`BasicPublishOptions::default()` 的 `mandatory` 为 `false`，消息不可路由时 Broker 静默丢弃，不返回错误。

---

## 3. 七类提示词依赖顺序与跳过规则

### 3.1 提示词分类与层级

| 层级 | PromptType | 序列化值 | 依赖项 | 失败影响 |
|------|-----------|---------|--------|---------|
| 场级 | `VideoPrompt` | `video_prompt` | 仅 scene_description | **任务失败** |
| 场级 | `MultiViewPrompt` | `multi_view_prompt` | scene_description + **video_prompt** | **任务失败** |
| 分镜 | `TextToImage` | `text_to_image` | video_prompt + multi_view_prompt + storyboard_content | 本分镜短路 |
| 分镜 | `SpatialCompositionDrawing` | `spatial_composition_drawing` | video_prompt + multi_view_prompt + storyboard_content + **TextToImage** | 本分镜短路 |
| 分镜 | `FusionImage` | `fusion_image` | video_prompt + multi_view_prompt + storyboard_content + **TextToImage + SpatialCompositionDrawing** | 本分镜短路 |
| 分镜 | `SoundEffect` | `sound_effect` | video_prompt + storyboard_content（**不依赖前 3 个分镜提示词**） | 本分镜短路 |
| 分镜 | `SpecialEffect` | `special_effect` | video_prompt + storyboard_content（**不依赖前 3 个分镜提示词**） | 本分镜短路 |

**代码依据**：
- 场级顺序在 [scene.rs:34-100](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L34-L100) 硬编码，`MultiViewPrompt` 的 `PromptContext.video_prompt` 被设置为 `Some(video_prompt_content.clone())`（[scene.rs:77](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L77)）。
- 分镜顺序由 [PromptType::storyboard_sequence()](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L31-L39) 定义。
- 分镜提示词的依赖通过 `PromptContext.previous_prompts` 传递（[storyboard.rs:49](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L49)），由 [PromptContext::get_previous()](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L350-L356) 检索。
- `SoundEffect` 和 `SpecialEffect` 的 system prompt 只引用 `video_prompt` 和 `storyboard_content`（[types.rs:325-346](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L325-L346)），不引用 `previous_prompts`。

### 3.2 分镜内短路与跳过规则

分镜处理在 [storyboard.rs:40-115](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L40-L115) 的循环中：

1. 按 `storyboard_sequence()` 顺序依次调用 `llm_client.generate()`。
2. **成功**：构造 `MediaPrompt::success`，将 `(prompt_type, content)` 追加到 `previous_prompts`，继续下一个类型。
3. **失败**：
   - 构造 `MediaPrompt::failed`（包含 error_message、error_code、response_snippet、duration_ms、retries）。
   - 设置 `has_error = true`。
   - 找到失败类型在 sequence 中的索引（[storyboard.rs:101](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L101)）。
   - **仅记录 warn 日志**（[storyboard.rs:103-109](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L103-L109)），**不**为跳过的类型插入任何 `MediaPrompt` 记录。
   - `break` 退出循环。

**重要事实**：被跳过的提示词类型在 MySQL 中**没有对应行**。例如 `TextToImage` 失败，则该分镜只有 1 条 `status=1` 的 `text_to_image` 记录，`spatial_composition_drawing`、`fusion_image`、`sound_effect`、`special_effect` 均无记录。

### 3.3 依赖图（提示词内容级）

```mermaid
graph LR
    VP[video_prompt<br/>场级] --> MVP[multi_view_prompt<br/>场级]
    VP --> T2I[text_to_image]
    MVP --> T2I
    T2I --> SCD[spatial_composition_drawing]
    T2I --> FI[fusion_image]
    SCD --> FI
    VP --> SE[sound_effect]
    VP --> SFE[special_effect]

    style VP fill:#ffcccc
    style MVP fill:#ffcccc
    style T2I fill:#ccffcc
    style SCD fill:#ccffcc
    style FI fill:#ccffcc
    style SE fill:#ccffcc
    style SFE fill:#ccffcc
```

> 红色 = 场级（失败导致任务失败）；绿色 = 分镜级（失败仅短路本分镜）

---

## 4. 并发与背压机制

### 4.1 两级信号量

| 信号量 | 定义位置 | 配置项 | 默认值 | 作用域 | 获取时机 | 释放时机 | 关闭方式 |
|--------|---------|--------|--------|--------|---------|---------|---------|
| `task_semaphore` | [main.rs:56](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L56) | `concurrency.max_tasks` | 5 | 全局，所有任务共享 | [consumer.rs:193](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193)，spawn 之前 | spawn 的任务结束时 drop `_permit`（[consumer.rs:211](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L211)） | **从不调用 `close()`**；停机仅设 watch 标志，等待 permit 的 acquire 不被中断 |
| `llm_semaphore` | [main.rs:57](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L57) | `concurrency.max_llm_requests` | 10 | 全局，所有 LLM 调用共享 | [client.rs:52](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L52)，每次 HTTP 请求前 | `generate()` 返回时 drop `_permit`（[client.rs:52](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L52)） | **从不调用 `close()`**；仅在 spawn 的任务内等待，不影响关闭控制流 |

### 4.2 RabbitMQ QoS 预取

- [consumer.rs:97-99](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L97-L99) 设置 `basic_qos(prefetch_count, ...)`，默认配置为 10（[config.demo.yaml:5](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.demo.yaml#L5)）。
- `no_ack: false`（[consumer.rs:117](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L117)），使用手动 ACK。

### 4.3 背压传导路径

```mermaid
graph TD
    subgraph 背压源
        LLM_LATENCY[LLM API 延迟/限流]
        MYSQL_LATENCY[MySQL 写入慢]
        MONGO_LATENCY[MongoDB 查询慢]
    end

    subgraph LLM 级背压
        LLM_LATENCY -->|每个请求持有 permit 更久| LLM_SEM_FULL[llm_semaphore 耗尽<br/>max_llm_requests]
        LLM_SEM_FULL -->|generate().await 阻塞| SCENES_BLOCKED[场景/分镜处理阻塞<br/>每个任务顺序执行]
    end

    subgraph 任务级背压
        SCENES_BLOCKED -->|单个任务耗时长| TASK_SEM_FULL[task_semaphore 耗尽<br/>max_tasks]
        MYSQL_LATENCY --> TASK_SEM_FULL
        MONGO_LATENCY --> TASK_SEM_FULL
        TASK_SEM_FULL -->|acquire_owned().await 阻塞<br/>consumer.rs:193<br/>select! 分支内等待，不再轮询 consumer.next()| NO_NEW_SPAWN[消费循环暂停 spawn 新任务<br/>当前 delivery 已取出但未处理]
    end

    subgraph Broker 级背压
        NO_NEW_SPAWN -->|未 ACK 消息数累积| PREFETCH_FULL[达到 prefetch_count<br/>默认 10]
        PREFETCH_FULL -->|RabbitMQ 不再投递| BROKER_PAUSE[Broker 暂停向该消费者投递]
    end
```

**关键细节**：
1. `consume_loop` 在 `tokio::select!` 中同时等待 `shutdown_rx.changed()` 和 `consumer.next()`（[consumer.rs:166-243](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L166-L243)）。
2. 当 `task_semaphore` 耗尽时，`acquire_owned().await`（[consumer.rs:193](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193)）会阻塞当前已选中的 `consumer.next()` 分支。**此时 `select!` 已经完成分支选择，`shutdown_rx.changed()` future 已被 drop**，停机信号在此 await 期间不会被响应。
3. 由于 `prefetch_count` 限制，未 ACK 的消息达到上限后，Broker 不会再投递新消息，形成端到端背压。
4. **停机盲区**：`acquire_owned().await` 不是在 `select!` 的 future 位置上等待，而是在分支内部等待。如果所有 `max_tasks` 个许可都被持有，且停机信号在等待许可期间到达，消费者不会立即响应——必须等到某个 in-flight 任务释放许可后，`acquire_owned()` 才返回，然后代码会用该许可 **spawn 一个新任务**（[consumer.rs:210](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L210)），循环回到 `select!` 顶部时才检测到停机。停机信号本身**不关闭信号量**（[main.rs:100-104](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L100-L104) 只 `send(true)`，从不调用 `task_semaphore.close()`），因此 [consumer.rs:196-204](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L196-L204) 的 `Err(_)` 分支在正常优雅停机时**不可达**（详见第 9 节）。

---

## 5. MySQL 持久化细节

### 5.1 表结构

表定义见 [schema.sql:9-27](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/sql/schema.sql#L9-L27)：

- 存储引擎：InnoDB
- 主键：`id BIGINT AUTO_INCREMENT`
- 索引：`idx_task_id (task_id)`、`idx_task_scene (task_id, scene_index)`
- **无唯一约束**：`(task_id, scene_index, storyboard_index, prompt_type)` 组合上没有 UNIQUE KEY。
- `status TINYINT NOT NULL DEFAULT 0`：0=成功，1=失败（[prompt.rs:50-53](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L50-L53)）。

### 5.2 批量写入逻辑

[MySqlRepo::batch_insert_prompts](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L31-L92)：

1. 空切片直接返回 `Ok(())`（[mysql.rs:32-34](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L32-L34)）。
2. `pool.begin()` 开启事务（[mysql.rs:36](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L36)）。
3. 按每 100 条分块（[mysql.rs:39](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L39)），构造多行 INSERT 语句。
4. 每块执行一次 `query.execute(&mut *tx).await?`（[mysql.rs:73](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L73)）。
5. 全部块成功后 `tx.commit().await?`（[mysql.rs:76](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L76)）。
6. 任何一步失败，`?` 提前返回，`tx` 被 drop 时自动 rollback。

**重要事实**：
- 使用参数化查询（`?` 占位符），无 SQL 注入风险。
- 单个事务包含所有提示词，要么全部写入，要么全部不写入。
- 没有 `INSERT ... ON DUPLICATE KEY UPDATE` 或先查后写的幂等逻辑。
- 没有为每个提示词记录独立的唯一键。

---

## 6. 失败场景矩阵

### 6.1 场级失败（video_prompt 或 multi_view_prompt）

**触发条件**：[scene.rs:48-54](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L48-L54) 或 [scene.rs:82-88](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L82-L88) 中 `llm_client.generate()` 返回 `Err`。

**LLM 失败的子情况**（见 [client.rs:115-162](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L115-L162)）：
- 4xx 错误：非重试，立即失败。
- 5xx / 网络错误：重试 `max_retries` 次（指数退避 1s, 2s, 4s...），全部失败后返回错误。
- 响应解析失败：非重试（`RESPONSE_PARSE_ERROR` / `RESPONSE_SCHEMA_ERROR`）。

| 维度 | 真实行为 |
|------|---------|
| **已生成数据** | 如果 `video_prompt` 失败：内存中无任何 `MediaPrompt`。<br/>如果 `multi_view_prompt` 失败：内存中有 1 条成功的 `video_prompt`（[scene.rs:57-66](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L57-L66)）。 |
| **已写入 MySQL** | **0 行**。批量写入在所有场景处理完成后才执行（[processor.rs:79-85](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L79-L85)），场级失败通过 `?` 提前返回，不会到达 MySQL。 |
| **已发布下游消息** | **无**。下游发布在 MySQL 写入成功后才执行。 |
| **Broker 处置** | `process()` 返回 `Err`，consumer 执行 `basic_nack(tag, requeue: false)`（[consumer.rs:221-228](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L221-L228)）。消息被拒绝且不重新入队。<br/>**如果队列配置了死信交换机（DLX）**，消息会进入死信队列；**如果没有配置 DLX**，消息被直接丢弃。代码中未声明 DLX 参数（[consumer.rs:101-110](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L101-L110)），是否有 DLX 取决于 Broker 端的离线策略配置，**无法从代码确认**。 |
| **再次投递结果** | `requeue: false` 意味着不会再次投递。除非有外部机制重发，否则任务永久丢失。 |
| **幂等保障** | **无**。代码不检查 MySQL 中是否已存在该 task_id 的记录。但由于场级失败时不会写入任何数据，所以即使重发也不会产生重复行——只是会重新调用 LLM 产生额外费用。 |

### 6.2 分镜中途失败

**触发条件**：[storyboard.rs:52-114](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L52-L114) 中某类分镜提示词 LLM 调用失败。

| 维度 | 真实行为 |
|------|---------|
| **已生成数据** | 该分镜中失败类型之前的提示词已成功生成并加入 `prompts`。<br/>失败类型本身构造 1 条 `MediaPrompt::failed`（[storyboard.rs:86-96](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L86-L96)）。<br/>后续类型**不生成任何记录**，仅打 warn 日志。<br/>其他分镜和其他场景不受影响。 |
| **已写入 MySQL** | 所有场景和分镜处理完成后，**全部**提示词（包括成功和失败的）在一个事务中批量写入。该分镜的失败记录 `status=1` 也会被持久化。 |
| **已发布下游消息** | **有**。分镜失败不导致任务失败（`process_storyboard` 返回 `StoryboardResult` 而非 `Result`），`process()` 最终返回 `Ok(())`，会发布 completion 消息。 |
| **Broker 处置** | `basic_ack(tag)`（[consumer.rs:215-219](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L215-L219)），消息被确认。 |
| **再次投递结果** | 不会再次投递（已 ACK）。失败的分镜提示词无法通过重投自动重试。 |
| **幂等保障** | **不适用**（不会重投）。但注意：下游收到 completion 消息后，如果下游系统认为"任务完成 = 所有提示词都成功"，则会产生误判（详见第 7 节风险 3）。 |

### 6.3 批量写入失败（MySQL 失败）

**触发条件**：[mysql.rs:31-92](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L31-L92) 中任何数据库操作失败（连接失败、死锁、约束违反、超时等）。

| 维度 | 真实行为 |
|------|---------|
| **已生成数据** | 内存中已有完整的 `all_prompts`（所有场景的成功和失败记录），但尚未写入数据库。 |
| **已写入 MySQL** | **0 行（事务回滚）**。`tx` 在出错时被 drop，SQLx 自动 rollback。即使某些 chunk 的 INSERT 已经执行，未 commit 的更改对其他事务不可见，且会被回滚。 |
| **已发布下游消息** | **无**。`?` 从 `batch_insert_prompts` 返回后，`process()` 提前返回，不执行 `publish_completion`。 |
| **Broker 处置** | `basic_nack(tag, requeue: false)`。消息被丢弃或进入 DLX。 |
| **再次投递结果** | 不会自动重投。如果手动重发：<br/>- 内存中的 LLM 结果已丢失，会**重新调用所有 LLM**。<br/>- 由于 MySQL 中无数据（事务回滚），不会产生重复行。<br/>- 但 LLM 结果可能不同（非确定性生成）。 |
| **幂等保障** | **无应用层幂等**。但由于事务原子性，失败时数据库无残留，重发不会导致重复。风险在于：如果 commit 成功但客户端收到超时错误（见 6.6 崩溃场景），则会产生重复。 |

### 6.4 下游发布失败

**触发条件**：[producer.rs:45-65](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L45-L65) 中 `basic_publish` 返回 `Err`。

**关键前提（代码核实）**：
- 生产者连接时**未调用** `channel.confirm_select()`（[producer.rs:21-42](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L21-L42) 无此调用，全仓库 grep 无 `confirm_select`），因此 RabbitMQ publisher confirm 机制未启用。
- `BasicPublishOptions::default()`（[producer.rs:54](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L54)）的 `mandatory` 字段为 `false`，`immediate` 为 `false`。
- 由于 `mandatory=false`，即使 `publish_queue` 不存在或无法路由，Broker 也会**静默丢弃消息**，不会通过 `basic.return` 将消息退回，`basic_publish` 也不会因此返回错误。
- [producer.rs:60-61](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L60-L61) 的双 `.await?`：第一个 await 将 publish 帧写入 lapin channel，第二个 await 等待 lapin 内部的 `Confirmation` future；在未启用 confirm 的情况下，这不等于等待 Broker 的发布确认，**无法保证 Broker 已收到或已路由消息**。

**实际会导致 `basic_publish` 返回 `Err` 的情况**（非常有限）：
- Channel 或 Connection 已关闭（网络断开、Broker 重启）。
- lapin 内部帧写入错误。
- 序列化失败（在 `basic_publish` 之前已通过 `?` 返回，见 [producer.rs:47-48](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L47-L48)）。

| 维度 | 真实行为 |
|------|---------|
| **已生成数据** | 全部提示词已在内存中。 |
| **已写入 MySQL** | **全部已写入且已 commit**（[processor.rs:79-85](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L79-L85) 在 publish 之前完成）。 |
| **已发布下游消息** | **无法确定**，分三种情况：<br/>1. `basic_publish` 返回 `Err`（连接已断）：帧可能未发出，也可能已写入 TCP 发送缓冲区但未到达 Broker。<br/>2. `basic_publish` 返回 `Ok` 但队列不存在：由于 `mandatory=false`，消息被 Broker 静默丢弃，**代码无感知，仍视为发布成功**。<br/>3. `basic_publish` 返回 `Ok` 且队列存在：消息已发送到 Broker，但因无 publisher confirm，客户端不掌握 Broker 持久化完成的时机；进程在 `Ok` 返回后立即崩溃，消息可能尚未刷盘。 |
| **Broker 处置（上游队列）** | 仅在 `basic_publish` 返回 `Err` 时：`process()` 返回 `Err`，consumer 执行 `basic_nack(tag, requeue: false)`，上游消息被丢弃或进入 DLX。<br/>在情况 2 和 3 下：`process()` 返回 `Ok`，上游消息被 ACK，即使下游消息实际已丢失。 |
| **再次投递结果** | 如果 `basic_publish` 返回 `Err` 导致上游 NACK，手动重发时 MySQL 已有完整数据，会产生**重复行**。<br/>如果 `basic_publish` 返回 `Ok` 但消息被静默丢弃（情况 2），上游已 ACK，不会重发，下游永远收不到 completion——**任务在无任何错误日志的情况下丢失下游通知**。 |
| **幂等保障** | **无**。发布成功路径（情况 2/3）下 MySQL 已提交且上游已 ACK，无重放机会。发布失败路径（情况 1）下重发必然重复写入。 |

### 6.5 ACK 失败

**触发条件**：[consumer.rs:217](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L217) 或 [consumer.rs:223](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L223) 中 `basic_ack` / `basic_nack` 返回 `Err`。

| 维度 | 真实行为 |
|------|---------|
| **已生成数据** | 任务已完整处理（成功或失败），所有副作用已发生。 |
| **已写入 MySQL** | 如果任务成功：**已写入**。如果任务失败：未写入。 |
| **已发布下游消息** | 如果任务成功：**已发布**（在 ACK 之前）。 |
| **Broker 处置** | 代码只记录 error 日志（[consumer.rs:218](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L218)、[consumer.rs:227](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L227)），**不重试 ACK/NACK**。<br/>如果 ACK 失败，消息仍为 unacked 状态。当连接断开时（消费者重连或进程重启），RabbitMQ 会将 unacked 消息**重新入队**（requeue=true 是 RabbitMQ 连接关闭时的默认行为）。 |
| **再次投递结果** | 消息会被重新投递给同一消费者（重连后）或其他消费者。<br/>- 任务成功路径：MySQL 重复写入 + 下游重复消息。<br/>- 任务失败路径：重新执行任务（LLM 重新调用），可能再次失败。 |
| **幂等保障** | **无**。ACK 失败后的重投与"进程在 ACK 前崩溃"效果相同。 |

### 6.6 进程在关键步骤间崩溃

以下按时间线列出关键崩溃点及其后果：

| 崩溃点 | MySQL 状态 | 下游消息状态 | 上游消息状态 | 重启后行为 | 重复风险 |
|--------|-----------|-------------|-------------|-----------|---------|
| **C1: MongoDB 查询后、LLM 调用前** | 无数据 | 未发布 | unacked → requeue | 重新执行，重新查 Mongo，重新调 LLM | 无（MySQL 无数据） |
| **C2: 场级 video_prompt 成功后、multi_view_prompt 前** | 无数据 | 未发布 | unacked → requeue | 重新执行，video_prompt 重新生成（LLM 结果丢失） | 无 |
| **C3: 某分镜处理中途** | 无数据 | 未发布 | unacked → requeue | 重新执行全部场景/分镜 | 无 |
| **C4: 所有 LLM 完成、MySQL BEGIN 后、COMMIT 前** | 事务未提交，**不可见**，连接断开后自动 rollback | 未发布 | unacked → requeue | 重新执行全部 LLM，重新写入 | 无（事务回滚） |
| **C5: MySQL COMMIT 后、publish_completion 调用前** | **已提交，有数据** | 未发布 | unacked → requeue | 重新执行：**MySQL 重复写入**，重新发布下游消息 | **高：重复行 + 可能重复下游消息** |
| **C6: publish_completion 返回 Ok 后、basic_ack 前** | **已提交，有数据** | `basic_publish` 已返回 Ok，但**无 publisher confirm**：消息可能已入 Broker 队列，也可能仍在 TCP/channel 缓冲区中因进程崩溃而丢失；`mandatory=false` 时若队列不存在则被静默丢弃 | unacked → requeue | 重新执行：**MySQL 重复写入**；下游消息可能重复（若 C6 时已到达 Broker）也可能缺失（若 C6 时未到达） | **高：重复行；下游消息状态不确定** |
| **C7: basic_ack 后** | 已提交 | 同 C6，无 confirm 保障 | acked（完成） | 无影响 | 无 |

**关键说明**：
- RabbitMQ 的 unacked 消息在连接断开时的行为：默认情况下会重新入队（requeue），这与代码中显式 NACK 的 `requeue: false` 不同。
- C5 和 C6 是数据重复的高风险窗口，因为 MySQL 已提交但上游消息尚未 ACK。
- C6 的下游消息状态比 C5 更不确定：由于生产者未启用 publisher confirm，`publish_completion` 返回 `Ok` 仅代表 lapin 接受了发布帧，不代表 Broker 已持久化消息。
- 代码中**没有任何机制**在重启后检查 MySQL 中是否已存在该 task_id 的数据。

---

## 7. 三大核心风险

### 风险 1：MySQL 重复写入（C5/C6 窗口 + 无唯一约束 + 无幂等检查）

**风险等级**：高

**代码证据**：
1. [schema.sql:9-27](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/sql/schema.sql#L9-L27) 中 `tb_media_prompt` 表只有普通索引 `idx_task_id` 和 `idx_task_scene`，没有 `UNIQUE KEY`。
2. [mysql.rs:31-92](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L31-L92) 的 `batch_insert_prompts` 使用纯 `INSERT`，没有 `INSERT IGNORE`、`ON DUPLICATE KEY UPDATE` 或先 `SELECT` 检查。
3. [processor.rs:79-94](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L79-L94) 中 MySQL 写入成功后、ACK 之前有两个操作（publish 和日志），存在时间窗口。
4. [consumer.rs:210-231](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L210-L231) 中任务在 spawn 中执行，进程被 SIGKILL 或 panic 时，已提交的 MySQL 事务无法回滚。

**可复验时间线**（以 C5 崩溃点为例）：
1. `t0`：消息投递，task_id=1001。
2. `t1`：所有 LLM 调用完成，`all_prompts` 有 N 条记录。
3. `t2`：`batch_insert_prompts` 执行，`tx.commit()` 成功返回，MySQL 中已有 N 行。
4. `t3`：在 `publish_completion` 调用前（[processor.rs:88](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L88)），进程被 `kill -9` 或容器被 OOM Kill。
5. `t4`：RabbitMQ 检测到连接断开，task_id=1001 的消息从 unacked 变为 ready，重新投递给重启后的消费者。
6. `t5`：消费者重新执行完整流程：查 Mongo、重新调用所有 LLM（结果可能不同）、再次 `batch_insert_prompts`。
7. `t6`：MySQL 中现在有 2N 行记录，同一 `(task_id, scene_index, storyboard_index, prompt_type)` 有重复。
8. `t7`：第二次运行执行 `publish_completion` 并 ACK，下游收到 1 条 completion 消息（C5 场景）。

若崩溃发生在 C6（`publish_completion` 返回 Ok 后、`basic_ack` 前），则由于生产者未启用 publisher confirm，下游消息可能已到达 Broker 也可能未到达，第二次运行还会再发布一次，下游可能收到 0、1 或 2 条 completion。

**影响**：
- 下游统计提示词数量时翻倍。
- 如果下游按 prompt_type 取最新一条，可能取到第二次运行的不同结果。
- LLM 费用翻倍。
- 数据库空间浪费。

---

### 风险 2：任务静默丢失（所有失败路径均 requeue=false 且代码未配置 DLX）

**风险等级**：高

**代码证据**：
1. [consumer.rs:223-225](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L223-L225) 任务失败时 `BasicNackOptions { requeue: false, .. }`。
2. [consumer.rs:183-186](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L183-L186) 反序列化失败时也 `requeue: false`。
3. [consumer.rs:101-110](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L101-L110) 队列声明时只设置了 `durable: true`，**没有设置 `x-dead-letter-exchange` 参数**。
4. [processor.rs:41-104](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L41-L104) 中以下情况均返回 `Err` 导致 NACK：
   - MongoDB 中找不到 script（`TaskFailed`）
   - script 无 scenes（`TaskFailed`）
   - 场级 LLM 失败（`AppError::Llm`）
   - MySQL 写入失败（`AppError::MySql`）
   - 下游发布时 channel/connection 已断开（`AppError::RabbitMq`，仅在 `basic_publish` 显式返回 `Err` 时；由于未启用 mandatory 和 publisher confirm，路由失败或队列不存在不会产生此错误，消息被静默丢弃）

**可复验时间线**：
1. `t0`：MongoDB 中暂时不存在 task_id=2002 的 script（上游投递消息早于 Mongo 写入，或 Mongo 网络分区）。
2. `t1`：消费者收到消息，`find_script_by_task_id` 返回 `None`，构造 `AppError::TaskFailed`。
3. `t2`：`process()` 返回 `Err`。
4. `t3`：consumer 执行 `basic_nack(tag, requeue=false)`。
5. `t4`：如果队列没有配置 DLX（代码未配置，取决于 Broker 策略），消息被**直接删除**。
6. `t5`：5 秒后 Mongo 中的 script 写入成功，但任务消息已经永久丢失。
7. `t6`：没有任何告警（只有 error 日志），上游认为任务已投递，下游永远收不到 completion。

**影响**：
- 任务永久丢失，需要人工介入或上游重发。
- 无死信队列可供事后排查和重放。
- MySQL 故障期间的所有任务都会被丢弃（因为 MySQL 失败也 NACK 且不重入队）。

---

### 风险 3：部分结果被下游误判为完全成功（分镜失败仍 ACK + 发布 completion）

**风险等级**：中高

**代码证据**：
1. [storyboard.rs:22-122](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L22-L122) 的 `process_storyboard` 返回 `StoryboardResult`（不是 `Result`），即使有提示词失败也不返回 `Err`。
2. [scene.rs:124-128](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L124-L128) 只累加 `failed_storyboards` 计数，不传播错误。
3. [processor.rs:67](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L67) 只累加计数，不检查是否超过阈值。
4. [processor.rs:88-94](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L88-L94) 无论有多少分镜失败，只要场级成功和 MySQL 写入成功，就发布 completion 消息。
5. [producer.rs:45-46](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L45-L46) completion 消息只有 `{ "task_id": <id> }`，**不包含**成功/失败计数或部分失败标志。
6. MySQL 中失败的提示词 `status=1`，被跳过的提示词**根本没有记录**，下游需要查询 MySQL 才能知道哪些缺失。

**可复验时间线**：
1. `t0`：task_id=3003 有 1 个场景，该场景有 3 个分镜。
2. `t1`：场级 video_prompt 和 multi_view_prompt 成功。
3. `t2`：分镜 1 全部 5 个提示词成功。
4. `t3`：分镜 2 的 text_to_image 因 LLM 400 错误（非重试）失败，后续 4 个提示词被跳过。该分镜只有 1 条 `status=1` 的记录。
5. `t4`：分镜 3 的 spatial_composition_drawing 在重试 1 次后仍失败（5xx），fusion_image 被跳过，但 sound_effect 和 special_effect **也不会执行**（因为 break 在 [storyboard.rs:112](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L112)，而 sound_effect/special_effect 在 sequence 中排在 fusion_image 之后）。
6. `t5`：MySQL 写入成功，包含：2 条场级成功 + 分镜1的5条成功 + 分镜2的1条失败 + 分镜3的1条成功(text_to_image) + 1条失败(spatial) = 10 行。
7. `t6`：发布 completion 消息 `{"task_id":3003}`。
8. `t7`：上游消息 ACK。
9. `t8`：下游服务收到 completion，认为任务 3003 已完成，开始处理。如果下游假设"completion = 7 类提示词全部就绪"，则会在读取缺失的 sound_effect/special_effect 时出错或产生不完整输出。

**影响**：
- 下游可能基于不完整数据生成媒体资产。
- 失败的分镜提示词无法自动重试（消息已 ACK）。
- 监控系统如果只看队列消费成功数，看不到部分失败。
- 日志中有 `failed_storyboards` 计数（[processor.rs:99](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L99)），但没有指标暴露给 Prometheus（[state.rs:26-38](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/state.rs#L26-L38) 的 `ServiceMetrics` 没有任务成功/失败/部分失败的计数器）。

---

## 8. LLM 重试策略详解

### 8.1 重试判定

[LlmClient::generate](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L51-L163) 中的重试逻辑：

| 错误类型 | retryable | 重试行为 | 错误码示例 |
|---------|-----------|---------|-----------|
| HTTP 4xx | `false` | 不重试，立即返回 | `HTTP_400`, `HTTP_401`, `HTTP_429`（注意：429 也被当作 4xx 不重试，见 [client.rs:203](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L203)） |
| HTTP 5xx | `true` | 最多 `max_retries` 次 | `HTTP_500`, `HTTP_502`, `HTTP_503` |
| 网络错误（reqwest error） | `true` | 最多 `max_retries` 次 | `NETWORK_ERROR` |
| 响应 JSON 解析失败 | `false` | 不重试 | `RESPONSE_PARSE_ERROR` |
| 响应 schema 不匹配（无 text 字段） | `false` | 不重试 | `RESPONSE_SCHEMA_ERROR` |

### 8.2 退避策略

- 第 1 次重试前等待：`1000 * 2^0 = 1000ms`（1 秒）
- 第 2 次重试前等待：`1000 * 2^1 = 2000ms`（2 秒）
- 第 N 次重试前等待：`1000 * 2^(N-1) ms`
- 代码位置：[client.rs:65-74](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L65-L74)
- `max_retries` 配置上限为 10（[config.rs:150-152](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/config.rs#L150-L152)），demo 配置为 1（[config.demo.yaml:25](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.demo.yaml#L25)）。

### 8.3 重试期间的信号量持有

`_permit` 在整个 `generate()` 调用期间持有（[client.rs:52](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L52)），包括退避等待时间。这意味着：
- 重试期间会占用 LLM 并发槽位。
- 如果 LLM 持续 5xx，`max_llm_requests` 个槽位会被等待重试的请求占满，导致其他任务的 LLM 调用也被阻塞。
- 退避期间没有释放 permit 让其他请求先执行，可能加剧拥塞。

---

## 9. 消费者重连与关闭语义

### 9.1 重连逻辑

[MqConsumer::run](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L46-L90) 的外层循环：

- 连接失败：指数退避，`reconnect_attempt` 累加，上限由 `reconnect_max_delay_ms` 控制（默认 30s）。
- 会话意外结束（delivery error、stream ended）：`reconnect_attempt` 重置为 1，从初始延迟开始。
- 每次重连前通过 `wait_before_reconnect` 等待，该函数使用 `tokio::select!` **同时监听 sleep 和 shutdown 信号**（[consumer.rs:143-159](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L143-L159)），因此重连等待期间停机信号可被即时响应。
- 外层循环在每次重连前检查 `*shutdown_rx.borrow()`（[consumer.rs:51](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L51)），停机后不再发起新连接。

> 注意：[consumer.rs:202](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L202) 中 `"task semaphore closed"` 触发 `Reconnect` 的分支在当前代码中**不可达**，因为信号量从未被关闭（见 9.2）。

### 9.2 优雅关闭的真实控制流

停机信号触发路径：[main.rs:100-104](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L100-L104) 收到 SIGTERM/Ctrl+C 后调用 `shutdown_tx.send(true)`，仅将 watch 通道值设为 `true`，**不调用** `task_semaphore.close()` 或 `llm_semaphore.close()`。

`consume_loop`（[consumer.rs:161-254](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L161-L254)）的停机行为分两种情况：

#### 情况 A：select! 正在等待时收到停机信号

如果 `tokio::select!`（[consumer.rs:166](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L166)）正同时等待 `shutdown_rx.changed()` 和 `consumer.next()`，此时停机信号到达，`shutdown_rx.changed()` 分支被选中，立即 break 出主循环（[consumer.rs:167-171](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L167-L171)）。随后等待 `join_set` 中所有已 spawn 的任务完成。这是预期的优雅关闭路径。

#### 情况 B：正在等待任务许可时收到停机信号（停机盲区）

如果 `consumer.next()` 已经返回了一条 delivery，代码已进入 `delivery` 分支并执行到 [consumer.rs:193](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193) 的 `self.task_semaphore.clone().acquire_owned().await`，此时：

1. `tokio::select!` 已完成分支选择，`shutdown_rx.changed()` future 已被 **drop**，停机信号在此 await 期间**不会被轮询**。
2. 停机信号处理函数只 `send(true)`，**不关闭信号量**，因此 `acquire_owned()` 不会因停机而返回 `Err`。
3. [consumer.rs:196-204](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L196-L204) 的 `Err(_)` 分支检查 `*shutdown_rx.borrow()` 并 break Shutdown，但该分支仅在信号量被 `close()` 时才可达——当前代码从不调用 `close()`，故此分支在优雅停机中**不可达**。
4. 如果所有 `max_tasks` 个许可都被 in-flight 任务持有，`acquire_owned().await` 会**一直阻塞**，直到某个 in-flight 任务完成并释放许可。
5. 当许可最终可用时，`acquire_owned()` 返回 `Ok(permit)`，代码继续执行到 [consumer.rs:210](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L210)，用刚获取的许可 **spawn 一个新任务**——即使此时停机信号早已发出。
6. 新任务 spawn 后，循环回到 `loop` 顶部，下一次 `tokio::select!` 立即检测到 `shutdown_rx.changed()`（watch 值已为 true），break 出主循环。
7. 然后 `while join_set.join_next().await.is_some() {}`（[consumer.rs:251](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L251)）等待所有任务完成，**包括步骤 5 中停机后新 spawn 的任务**。

#### 情况 B 的时间线

```
t0: 5 个任务全部在执行，task_semaphore 许可耗尽
t1: consumer.next() 返回第 6 条消息，进入 delivery 分支
t2: acquire_owned().await 阻塞（无许可）
t3: SIGTERM 到达，shutdown_tx.send(true)
    → 但 select! 已不在等待 shutdown_rx，无人响应
t4: 某个 in-flight 任务完成，释放 1 个许可
t5: acquire_owned() 返回 Ok(permit)
t6: join_set.spawn(第 6 个任务)  ← 停机后仍 spawn 新任务
t7: 循环回 select!，检测到 shutdown，break
t8: 等待 join_set 中全部 6 个任务完成
```

#### 关闭超时

`join_set` 中的任务如果卡住（如 LLM 请求挂起直到 HTTP timeout 120s），关闭过程会等待最多该任务的剩余超时时间。代码没有设置独立的关闭超时。

#### LLM 信号量的关闭

`llm_semaphore` 同样从未被 `close()`。但由于 LLM 调用发生在已 spawn 的任务内部，且优雅关闭会等待这些任务完成，LLM 信号量不关闭只影响 in-flight 任务的执行速度，不影响关闭控制流。在任务内部，`generate()` 的 `acquire().await`（[client.rs:52-56](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L52-L56)）最终会因前序 LLM 调用完成释放许可而获得执行机会。

---

## 10. 实际查看的文件清单

| 文件路径 | 阅读范围 | 用途 |
|---------|---------|------|
| [backend/src/task/processor.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs) | 全文 | 主编排逻辑 |
| [backend/src/task/scene.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs) | 全文 | 场级处理、2 类场级提示词顺序 |
| [backend/src/task/storyboard.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs) | 全文 | 分镜处理、5 类分镜提示词短路逻辑 |
| [backend/src/task/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/mod.rs) | 全文 | 模块导出 |
| [backend/src/mq/consumer.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs) | 全文 | RabbitMQ 消费、ACK/NACK、并发控制、重连 |
| [backend/src/mq/producer.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs) | 全文 | 下游发布（未启用 publisher confirm，mandatory=false） |
| [backend/src/mq/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/mod.rs) | 全文 | 模块导出 |
| [backend/src/db/mongo.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mongo.rs) | 全文 | MongoDB 查询 |
| [backend/src/db/mysql.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs) | 全文 | MySQL 事务、批量 INSERT |
| [backend/src/db/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mod.rs) | 全文 | 模块导出 |
| [backend/src/llm/client.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs) | 全文 | LLM HTTP 调用、重试、信号量 |
| [backend/src/llm/types.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs) | 全文 | PromptContext、7 类 system prompt、适配器 |
| [backend/src/llm/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/mod.rs) | 全文 | 模块导出 |
| [backend/src/model/prompt.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs) | 全文 | PromptType 枚举、MediaPrompt 结构 |
| [backend/src/model/script.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/script.rs) | 全文 | MongoDB 文档模型、TaskMessage |
| [backend/src/model/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/mod.rs) | 全文 | 模块导出 |
| [backend/src/error.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/error.rs) | 全文 | AppError、LlmError 重试语义 |
| [backend/src/config.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/config.rs) | 全文 | 配置结构与校验 |
| [backend/src/main.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs) | 全文 | 依赖装配、信号量初始化、优雅关闭 |
| [backend/src/server/state.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/state.rs) | 全文 | 健康检查、Prometheus 指标 |
| [backend/src/server/handler.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/handler.rs) | 全文 | HTTP 路由（确认无业务处理） |
| [backend/src/server/rate_limit.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/rate_limit.rs) | 全文 | HTTP 限流（与任务处理无关） |
| [backend/sql/schema.sql](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/sql/schema.sql) | 全文 | 表结构、索引 |
| [backend/config/config.demo.yaml](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.demo.yaml) | 全文 | 默认配置值 |
| [docs/project_design.md](file:///Users/huwenjie/项目/gsb/gsb-00412/docs/project_design.md) | 全文 | 设计文档（仅用于对照，不作为代码事实） |

---

## 11. 无法从代码确认的事项

以下事项依赖运行时环境、Broker 配置或外部系统，**无法仅通过静态代码分析确认**：

1. **RabbitMQ 死信队列配置**：代码中队列声明未设置 `x-dead-letter-exchange`，但 Broker 可能通过 policy 全局配置 DLX。NACK(`requeue=false`) 的消息最终是进入 DLX 还是被丢弃，取决于 Broker 策略。
2. **RabbitMQ 消息 TTL**：代码未设置消息 TTL 或队列 TTL，无法确认消息是否会过期。
3. **MongoDB 索引**：代码只查询 `task_id` 字段（[mongo.rs:41](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mongo.rs#L41)），但 `scripts` 集合上是否有 `task_id` 索引无法从代码确认（MongoDB 通常不自动创建索引）。
4. **MySQL 事务隔离级别**：使用 sqlx 默认配置，未显式设置隔离级别。InnoDB 默认是 `REPEATABLE READ`，但这取决于 MySQL 服务器配置。
5. **LLM API 的实际行为**：代码支持 `openai_compatible` 和 `simple_text_json` 两种适配器，但实际使用的 LLM 服务是否遵守 OpenAI 格式、是否真的在 429 时不应该重试、空内容是否算成功，都取决于实际 API。
6. **下游消费者的处理逻辑**：`media_task_out` 队列的消费者不在本仓库中，无法确认它如何处理 completion 消息、是否校验 MySQL 数据完整性。
7. **上游生产者的重试/重发逻辑**：向 `media_task_in` 投递消息的生产者不在本仓库中，无法确认它是否有重试机制、是否使用 publisher confirm。
8. **生产环境配置值**：`config.yaml` 未纳入版本控制（在 `.gitignore` 中），无法确认生产环境的 `max_tasks`、`max_llm_requests`、`prefetch_count`、`max_retries` 等实际值。
9. **lapin 2.x 在未调用 `confirm_select()` 时双 await 的精确行为**：代码使用了 `basic_publish().await?.await?`，且全仓库未调用 `confirm_select()`。已确认这不等同于 publisher confirm，`mandatory=false` 时不可路由消息被静默丢弃；但第二次 await 具体在 lapin 内部等待什么（帧刷盘、channel 接收、还是立即就绪），需要查阅 lapin 2.x 源码确认，不影响"无 Broker 发布确认"这一结论。
10. **进程崩溃时 MySQL 连接的 rollback 行为**：理论上 MySQL 会在连接断开时自动 rollback 未提交的事务，但如果是 COMMIT 写入 TCP 缓冲区后、客户端收到确认前崩溃，实际行为取决于 MySQL 协议和网络时序。
11. **`media_task_out` 队列在运行时是否存在**：生产者在 `connect()` 时会声明 `publish_queue`（[producer.rs:25-34](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L25-L34)），服务启动时若队列不存在会被创建。但如果运行期间队列被管理员删除，由于 `mandatory=false` 且无 publisher confirm，后续发布的消息会被静默丢弃，`publish_completion` 仍返回 `Ok`，代码无感知。

---

## 12. 最小验证方案

以下测试可在不修改业务代码的前提下验证上述结论。建议使用 docker-compose 启动依赖，或使用项目已有的 e2e 脚本框架。

### 12.1 验证重复写入（风险 1）

**目的**：验证 MySQL COMMIT 后、ACK 前崩溃会导致重复行。

**步骤**：
1. 启动 RabbitMQ、MongoDB、MySQL。
2. 在 MongoDB 插入一条 task_id=9001 的 script，包含 1 个场景 1 个分镜。
3. 启动服务，配置 `max_tasks=1`，使用 mock LLM（`simple_text_json` + `/mock-llm`）。
4. 向 `media_task_in` 投递 `{"task_id":9001}`。
5. 等待 MySQL 中出现数据后（轮询 `SELECT COUNT(*) FROM tb_media_prompt WHERE task_id=9001`），立即 `kill -9` 服务进程。
6. 重启服务。由于 RabbitMQ 连接断开，unacked 消息会 requeue。
7. 等待消息被重新消费。
8. 查询 `SELECT prompt_type, COUNT(*) FROM tb_media_prompt WHERE task_id=9001 GROUP BY prompt_type`。

**预期结果**（基于代码分析）：每个 prompt_type 有 2 行，总计 14 行（2 场级 + 5 分镜 × 2 次）。

**关键观测点**：
- 第二次运行时日志应显示 "Starting task processing" 且 task_id=9001。
- MySQL 中无唯一约束阻止重复。
- 下游 `media_task_out` 收到的 completion 消息数量**不确定**（可能 0、1 或 2 条）：崩溃发生在 `publish_completion` 调用前则为 0 条；崩溃发生在 `publish_completion` 返回 Ok 后但进程退出前，因无 publisher confirm，消息可能已到达 Broker 也可能未到达，无法仅凭代码预测。

### 12.2 验证任务丢失（风险 2）

**目的**：验证 NACK(requeue=false) 在无 DLX 时消息被丢弃。

**步骤**：
1. 启动 RabbitMQ（不要配置 DLX policy）、MongoDB、MySQL。
2. **不要**在 MongoDB 中插入 task_id=9002 的 script。
3. 向 `media_task_in` 投递 `{"task_id":9002}`。
4. 观察服务日志，应出现 "Script not found for task_id=9002" 和 "Task failed, NACKing (no requeue)"。
5. 查询 RabbitMQ 管理 API：`/api/queues/%2F/media_task_in`，检查 `messages` 和 `messages_ready`。
6. 检查 `media_task_in` 队列是否有死信交换机配置。

**预期结果**：消息从队列中消失，`messages` 计数为 0，无 DLX 路由。

### 12.3 验证分镜部分失败仍发布 completion（风险 3）

**目的**：验证分镜失败不阻止 completion 发布，且跳过的提示词无记录。

**步骤**：
1. 启动依赖和服务，使用一个会在第 2 个分镜 text_to_image 时返回 400 的 mock LLM（可临时修改 [handler.rs:135](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/handler.rs#L135) 的 mock 返回，但这属于测试代码修改；或者使用外部 mock 服务器）。
2. 在 MongoDB 插入 task_id=9003，1 个场景，2 个分镜。
3. 投递消息。
4. 查询 MySQL：`SELECT prompt_type, status FROM tb_media_prompt WHERE task_id=9003 ORDER BY id`。
5. 消费 `media_task_out` 队列，检查 completion 消息内容。

**预期结果**：
- MySQL 中有：2 条场级成功 + 分镜1的5条成功 + 分镜2的1条失败(text_to_image) = 8 行。
- 分镜2的 spatial_composition_drawing、fusion_image、sound_effect、special_effect **无记录**。
- `media_task_out` 收到 `{"task_id":9003}`，无失败计数信息。
- 上游消息被 ACK。

### 12.4 验证 LLM 信号量背压

**目的**：验证 `max_llm_requests` 限制并发 LLM 调用数。

**步骤**：
1. 配置 `max_tasks=5`、`max_llm_requests=2`。
2. 使用一个延迟 2 秒返回的 mock LLM 端点。
3. 一次性投递 5 个任务消息（每个任务 1 场景 1 分镜 = 7 次 LLM 调用）。
4. 在 mock LLM 端点统计并发请求数（通过时间戳记录请求进入和离开）。

**预期结果**：任意时刻最多 2 个并发 LLM HTTP 请求。任务级并发最多 5，但 LLM 调用被串行化到 2 个槽位。

### 12.5 验证优雅关闭等待 in-flight 任务（情况 A）

**目的**：验证在 `select!` 等待期间收到停机信号时，正在处理的任务会被等待完成。

**步骤**：
1. 配置 `max_tasks=1`，使用延迟 5 秒返回的 mock LLM。
2. 投递 1 个任务（1 场景 1 分镜 = 7 次 LLM 调用）。
3. 等待日志显示 "Received task message" 且第一个 LLM 调用已发出（确认任务已 spawn 并开始执行）。
4. 发送 SIGTERM。
5. 观察日志和进程退出时间。

**预期结果**：
- 日志立即显示 "Shutdown signal received, stopping consumer"（因为此时 select! 正在等待，停机信号被即时响应）。
- 日志显示 "Waiting for in-flight tasks to complete"。
- 当前任务继续执行完毕（所有 7 个 LLM 调用完成，MySQL 写入，下游发布）。
- 进程在任务完成后退出。

### 12.6 验证停机盲区：等待许可时停机不被响应（情况 B）

**目的**：验证当所有任务许可被占用、代码在 `acquire_owned().await` 阻塞时收到停机信号，消费者不会立即响应，且会在许可释放后 spawn 额外任务。

**步骤**：
1. 配置 `max_tasks=2`，`prefetch_count=5`，使用延迟 5 秒返回的 mock LLM。
2. 一次性投递 3 个任务消息（task_id=9006a、9006b、9006c）。
3. 等待前 2 个任务被 spawn 并开始执行（日志显示 "Starting task processing" 两次）。
4. 第 3 个任务应已被 `consumer.next()` 取出，但在 `acquire_owned().await` 处等待（日志显示 "Received task message" 但无 "Starting task processing"）。
5. 立即发送 SIGTERM。
6. 观察日志序列和进程退出时间。
7. 查询 MySQL 中 3 个 task_id 的数据。
8. 查询 `media_task_out` 队列消息数。

**预期结果**（基于代码分析）：
- SIGTERM 后**不会立即**出现 "Shutdown signal received, stopping consumer"——因为 `acquire_owned().await` 阻塞在 select! 分支内，停机信号未被轮询。
- 约 5 秒后，前 2 个任务中的一个完成，释放 1 个许可。
- 第 3 个任务**仍会被 spawn**（日志出现第三个 "Starting task processing"），即使停机信号早已发出。
- 随后循环回到 select! 顶部，才检测到停机，显示 "Shutdown signal received, stopping consumer"。
- 等待第 3 个任务也执行完毕。
- MySQL 中 3 个任务都有数据（而非只有 2 个）。
- 进程总退出时间 ≈ 10 秒（两批任务各 5 秒），而非 5 秒。
- 这验证了 [consumer.rs:193](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193) 的停机盲区和 [main.rs:103](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L103) 不关闭信号量的事实。

### 12.7 验证下游消息静默丢失（无 publisher confirm + mandatory=false）

**目的**：验证发布到不存在的队列时，`publish_completion` 仍返回 `Ok`，上游消息被 ACK。

**步骤**：
1. 启动 RabbitMQ、MongoDB、MySQL。
2. 在服务启动**之前**或之后删除 `media_task_out` 队列（注意：生产者启动时会声明该队列，因此需要在生产者连接后、任务处理前删除；可临时配置一个不存在的 `publish_queue` 名称）。
3. 或者：配置 `publish_queue` 为一个不会被声明的名称，使消息路由不到任何队列。
4. 在 MongoDB 插入有效 script，投递任务消息。
5. 等待任务处理完成。
6. 检查日志是否有错误。
7. 检查上游队列消息是否被 ACK。
8. 检查 `media_task_out`（或配置的错误队列名）是否有消息。

**预期结果**：
- 任务正常完成，日志显示 "Task completed successfully" 和 "Published completion message"。
- 上游消息被 ACK（无 NACK 日志）。
- 下游队列中**无消息**（被 Broker 静默丢弃）。
- 无任何错误日志——这就是无 publisher confirm + `mandatory=false` 的静默丢失行为。

---

## 附录：关键符号索引

| 符号 | 文件 | 行号 | 说明 |
|------|------|------|------|
| `TaskProcessor::process` | [processor.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L41-L104) | 41-104 | 端到端任务编排 |
| `process_scene` | [scene.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L25-L146) | 25-146 | 场级处理 |
| `process_storyboard` | [storyboard.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L22-L122) | 22-122 | 分镜处理 |
| `MqConsumer::consume_loop` | [consumer.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L161-L254) | 161-254 | 消费主循环 |
| `MqProducer::publish_completion` | [producer.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L45-L65) | 45-65 | 下游发布 |
| `LlmClient::generate` | [client.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L51-L163) | 51-163 | LLM 调用+重试 |
| `MySqlRepo::batch_insert_prompts` | [mysql.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L31-L92) | 31-92 | 批量事务写入 |
| `MongoRepo::find_script_by_task_id` | [mongo.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mongo.rs#L40-L58) | 40-58 | 剧本查询 |
| `PromptType::storyboard_sequence` | [prompt.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L31-L39) | 31-39 | 分镜提示词顺序 |
| `PromptContext::build_system_prompt` | [types.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L255-L348) | 255-348 | 7 类提示词模板 |
| `MediaPrompt::success` | [prompt.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L73-L97) | 73-97 | 成功记录构造 |
| `MediaPrompt::failed` | [prompt.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L99-L124) | 99-124 | 失败记录构造 |
