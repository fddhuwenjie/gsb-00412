# Processor 调用链分析：消息投递 → 七类提示词持久化 → 下游发布 → ACK/NACK

> 分析入口：[processor.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs)
> 分析方法：沿真实调用链静态阅读全部相关源码；所有结论均引用实际文件路径与符号名称。
> 外部库行为（lapin 2.5.5、sqlx 0.7.4）已核对其发布版本源码，见文末「外部库行为核对」。
> 本文不修改任何业务代码，仅为分析文档。

---

## 1. 组件依赖图

```mermaid
graph TD
    subgraph Broker[RabbitMQ]
        Q_IN["media_task_in<br/>(durable, 代码声明无 DLX 参数)"]
        Q_OUT["media_task_out<br/>(durable, persistent msg)"]
    end

    MAIN["main::run<br/>main.rs"] --> CONSUMER["MqConsumer::run / consume_loop<br/>mq/consumer.rs"]
    MAIN --> PRODUCER["MqProducer::connect / publish_completion<br/>mq/producer.rs"]
    MAIN --> PROC["Arc&lt;TaskProcessor&gt;<br/>task/processor.rs"]
    MAIN --> SEM_T["task_semaphore = Semaphore(max_tasks=5)<br/>main.rs:56"]
    MAIN --> SEM_L["llm_semaphore = Semaphore(max_llm_requests=10)<br/>main.rs:57"]

    CONSUMER -->|"acquire_owned (消费循环内)"| SEM_T
    CONSUMER -->|"JoinSet.spawn → process()"| PROC
    PROC --> MONGO["MongoRepo::find_script_by_task_id<br/>db/mongo.rs (只读)"]
    PROC --> SCENE["scene::process_scene<br/>task/scene.rs"]
    SCENE --> SB["storyboard::process_storyboard<br/>task/storyboard.rs"]
    SCENE --> LLM["LlmClient::generate<br/>llm/client.rs"]
    SB --> LLM
    LLM -->|"acquire (每次调用，含重试期间)"| SEM_L
    LLM -->|"HTTP POST (reqwest)"| EXT["外部 LLM API"]
    PROC --> MYSQL["MySqlRepo::batch_insert_prompts<br/>db/mysql.rs (单事务, 纯 INSERT)"]
    PROC --> PRODUCER
    PRODUCER -->|"basic_publish (无 confirm_select)"| Q_OUT
    Q_IN -.->|"basic_consume no_ack=false, prefetch=10"| CONSUMER
    PROC -.->|"成功→basic_ack / 失败→basic_nack(requeue=false)"| Q_IN

    classDef store fill:#eef,stroke:#557;
    classDef mq fill:#efe,stroke:#575;
    class MONGO,MYSQL store;
    class Q_IN,Q_OUT mq;
```

关键装配点（[main.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L50-L116)）：

- 两个信号量在 [main.rs:56-57](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L56-L57) 创建：`task_semaphore = Semaphore::new(config.concurrency.max_tasks)`、`llm_semaphore = Semaphore::new(config.concurrency.max_llm_requests)`；配置值见 [config.yaml:27-29](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.yaml#L27-L29)（`max_tasks: 5`、`max_llm_requests: 10`）。
- `LlmClient` 持有 `llm_semaphore`（[client.rs:28-43](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L28-L43)）；`MqConsumer` 持有 `task_semaphore`（[consumer.rs:30-42](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L30-L42)）。
- `TaskProcessor` 聚合 `MongoRepo / MySqlRepo / LlmClient / MqProducer`（[processor.rs:14-34](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L14-L34)）。
- 生产者与消费者使用**各自独立的 TCP 连接**：生产者在 [producer.rs:21-42](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L21-L42) 自建连接；消费者每次重连在 [consumer.rs:92-130](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L92-L130) 新建连接。

---

## 2. 正常路径端到端时序图

```mermaid
sequenceDiagram
    autonumber
    participant UP as 上游投递方
    participant MQ as RabbitMQ<br/>(media_task_in)
    participant CL as MqConsumer<br/>(consume_loop)
    participant ST as task_semaphore(5)
    participant TP as TaskProcessor
    participant MG as MongoDB<br/>(scripts)
    participant LL as LlmClient<br/>+llm_semaphore(10)
    participant DB as MySQL<br/>(tb_media_prompt)
    participant PR as MqProducer
    participant OUT as media_task_out

    UP->>MQ: publish {"task_id":N} (durable)
    MQ->>CL: basic_deliver (受 prefetch=10 限制)
    Note over CL: consumer.rs:179-189 反序列化失败→basic_nack(requeue=false)
    CL->>ST: acquire_owned().await (consumer.rs:193)<br/>★获取不到则消费循环停在此处
    ST-->>CL: OwnedSemaphorePermit
    CL->>TP: JoinSet.spawn(process(msg)) (consumer.rs:210-231)

    TP->>MG: find_script_by_task_id(N) (processor.rs:46)
    MG-->>TP: ScriptDocument{scenes[]}
    Note over TP: scenes 为空→TaskFailed (processor.rs:48-52)

    loop 每个 scene（串行, processor.rs:64-69）
        TP->>LL: generate(video_prompt) (scene.rs:48)
        LL->>LL: acquire llm 许可 (client.rs:52)<br/>5xx/网络错误重试 max_retries 次
        LL-->>TP: LlmResult{content, metrics}
        Note over TP: 失败→? 传播, 整个任务失败 (scene.rs:48-54)
        TP->>LL: generate(multi_view_prompt, 带 video 内容) (scene.rs:82)
        LL-->>TP: LlmResult
        Note over TP: 失败→? 传播, 整个任务失败 (scene.rs:82-88)
        loop 每个 storyboard（串行, scene.rs:105-129）
            TP->>LL: generate(text_to_image) (storyboard.rs:52)
            LL-->>TP: Ok / Err
            Note over TP: Ok→push success 行并加入 previous_prompts<br/>Err→push 1 条 failed 行, 后续类型仅 warn 跳过, break
            TP->>LL: generate(spatial_composition_drawing)
            TP->>LL: generate(fusion_image)
            TP->>LL: generate(sound_effect)
            TP->>LL: generate(special_effect)
            Note over TP: 分镜级失败被吞掉：仅 has_error 计数 (storyboard.rs:117-121)
        end
    end

    TP->>DB: batch_insert_prompts(all_prompts) (processor.rs:79)
    Note over DB: BEGIN; 每 100 行一条多值 INSERT; COMMIT (mysql.rs:36-76)<br/>纯 INSERT, 无唯一键冲突保护
    DB-->>TP: Ok / Err(→? 传播→NACK)

    TP->>PR: publish_completion(task_id) (processor.rs:88)
    PR->>OUT: basic_publish delivery_mode=2 (producer.rs:50-61)<br/>未启用 publisher confirms
    Note over PR: 第二次 await 返回 NotRequested（不等待 Broker 确认）
    PR-->>TP: Ok / Err(→? 传播→NACK；此时 MySQL 已提交)

    alt process() 返回 Ok
        CL->>MQ: basic_ack(tag) (consumer.rs:217)<br/>失败仅 log
    else process() 返回 Err
        CL->>MQ: basic_nack(tag, requeue=false) (consumer.rs:223-228)<br/>失败仅 log
    end
    Note over CL,MQ: basic.ack/nack 为单向方法无 Broker 应答；帧报错或断连窗口内<br/>消息是否重投不确定；进程在调用确认前崩溃则必然重投（见第 5 节）
```

数据形态事实：

- 每个 scene 生成 **2 条场级行**（`video_prompt`、`multi_view_prompt`，`storyboard_index = NULL`），每个 storyboard 最多 **5 条分镜级行**。1 个 scene × 2 个 storyboard 全成功 = **12 行**，与 [e2e_full_test.sh:305-334](file:///Users/huwenjie/项目/gsb/gsb-00412/scripts/e2e_full_test.sh#L305-L334) 中 `expected_total=12` 一致。
- 所有行**只在全部 scene 处理完后一次性批量写入**（[processor.rs:61-85](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L61-L85)），处理过程中没有任何增量落库。
- 下游消息体只有 `task_id`（[producer.rs:46-48](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L46-L48)，结构见 [script.rs:32-35](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/script.rs#L32-L35)），**不携带**成功/失败计数。

---

## 3. 七类提示词：依赖顺序与跳过规则

七类类型定义于 [prompt.rs:7-15](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L7-L15)，系统提示词组装在 [types.rs:255-348](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L255-L348) 的 `PromptContext::build_system_prompt`。

```mermaid
graph LR
    SD["scene_description<br/>(Mongo)"] --> VP["1. video_prompt<br/>场级"]
    VP --> MVP["2. multi_view_prompt<br/>场级, 输入含 video_prompt"]
    SBX["storyboard_content<br/>(Mongo)"] --> T2I["3. text_to_image<br/>分镜级"]
    VP --> T2I
    MVP --> T2I
    T2I --> SCD["4. spatial_composition_drawing<br/>previous_prompts 取 t2i"]
    T2I --> FUS["5. fusion_image<br/>previous_prompts 取 t2i+scd"]
    SCD --> FUS
    VP --> SE["6. sound_effect<br/>仅用 video_prompt+分镜内容"]
    SBX --> SE
    VP --> SFE["7. special_effect<br/>仅用 video_prompt+分镜内容"]
    SBX --> SFE

    classDef scene fill:#fdd,stroke:#a55;
    classDef sb fill:#ddf,stroke:#55a;
    class VP,MVP scene;
    class T2I,SCD,FUS,SE,SFE sb;
```

| # | 类型 (`as_str`) | 级别 | 输入依赖（代码位置） | 失败影响面 |
|---|---|---|---|---|
| 1 | `video_prompt` | 场级 | 场景描述（[scene.rs:37-46](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L37-L46)、[types.rs:257-265](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L257-L265)） | `?` 传播 → **整个任务失败**（[scene.rs:48-54](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L48-L54)） |
| 2 | `multi_view_prompt` | 场级 | 场景描述 + **video_prompt 内容**（[scene.rs:71-80](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L71-L80)、[types.rs:266-276](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L266-L276)） | `?` 传播 → **整个任务失败**（[scene.rs:82-88](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L82-L88)） |
| 3 | `text_to_image` | 分镜级 | video + multi_view + 分镜内容（[types.rs:277-289](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L277-L289)） | 本分镜短路 |
| 4 | `spatial_composition_drawing` | 分镜级 | 同上 + `get_previous(TextToImage)`（[types.rs:290-305](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L290-L305)） | 依赖 3；3 失败则跳过 |
| 5 | `fusion_image` | 分镜级 | 同上 + `get_previous(TextToImage)` + `get_previous(SpatialCompositionDrawing)`（[types.rs:306-324](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L306-L324)） | 依赖 3、4；任一先失败则跳过 |
| 6 | `sound_effect` | 分镜级 | 仅 video_prompt + 分镜内容（[types.rs:325-335](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L325-L335)） | 提示词文本不依赖 3-5，但**顺序上仍被短路** |
| 7 | `special_effect` | 分镜级 | 仅 video_prompt + 分镜内容（[types.rs:336-346](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L336-L346)） | 同上，顺序上被短路 |

跳过/短路规则（[storyboard.rs:38-115](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L38-L115)）：

1. 分镜级固定顺序来自 `PromptType::storyboard_sequence()`（[prompt.rs:31-39](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L31-L39)）：`text_to_image → spatial_composition_drawing → fusion_image → sound_effect → special_effect`。
2. 每个成功结果 push 一条 `MediaPrompt::success` 行，并把 `(prompt_type, content)` 追加到 **本分镜私有的** `previous_prompts`（[storyboard.rs:62-73](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L62-L73)）。
3. 首个失败：push **恰好 1 条** `MediaPrompt::failed` 行（status=1，[storyboard.rs:86-96](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L86-L96)），`has_error=true`，然后对剩余类型**只打 `warn!` 日志、不产生任何行**（[storyboard.rs:100-112](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L100-L112)），`break`。
4. 分镜失败**不**向上传播：`process_storyboard` 返回 `StoryboardResult` 而非 `Result`（[storyboard.rs:22-30](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L22-L30)）；`process_scene` 只累加 `failed_storyboards` 计数（[scene.rs:124-128](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L124-L128)）；processor 仅把该计数写进日志字段（[processor.rs:67](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L67)、[processor.rs:72-77](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L72-L77)、[processor.rs:96-101](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L96-L101)），**任务照常视为成功**。
5. 场级与分镜级的本质差异：场级两类提示词失败用 `?` 传播中止任务（[scene.rs:48](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L48)、[scene.rs:82](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L82)）；分镜级五类提示词失败被吞掉。
6. scene 之间也是串行且场级失败即中止：若第 3 个 scene 的 `video_prompt` 失败，前 2 个 scene 已生成的全部提示词**只存在于内存 `all_prompts` 中**（[processor.rs:61-69](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L61-L69)），随错误返回被丢弃，不写库。

LLM 重试规则（[client.rs:51-163](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L51-L163)）：

- 重试循环 `for attempt in 0..=max_retries`（[client.rs:64](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L64)）：共 `max_retries + 1` 次尝试；配置 `max_retries: 3`（[config.yaml:25](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.yaml#L25)）即最多 4 次请求；退避 1s、2s、4s（[client.rs:65-75](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L65-L75)）。
- **可重试**：网络错误/超时（[client.rs:177-180](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L177-L180)）、HTTP 5xx（[client.rs:211-219](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L211-L219)）。
- **不可重试（立即失败）**：HTTP 4xx（[client.rs:203-210](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L203-L210)，**注意 429 也被归入 4xx 不重试**）、2xx 响应体读取失败（[client.rs:185-190](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L185-L190)）、响应 JSON 解析失败/结构不符（[types.rs:100-108](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L100-L108)、[types.rs:149-166](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L149-L166)，错误码 `RESPONSE_PARSE_ERROR` / `RESPONSE_SCHEMA_ERROR`）。
- **空内容视为成功**：HTTP 2xx 但 `content.trim().is_empty()`（含 OpenAI 适配器 `choices` 为空时 `unwrap_or_default()` 得到空串，[types.rs:111-116](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L111-L116)）仅打 `warn!`，仍返回 `Ok(LlmResult)`（[client.rs:83-113](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L83-L113)）→ 落库为 status=0、`prompt_content` 为空串的成功行。

---

## 4. 两级并发限制与背压形成

```mermaid
graph TD
    A["RabbitMQ: media_task_in 持久队列<br/>(消息可无限积压在 Broker)"] -->|"prefetch_count=10<br/>consumer.rs:97-99 (Qos, global=false)"| B["Broker 最多向该 channel 推送 10 条未 ACK 消息"]
    B --> C["consume_loop 逐条拉取<br/>consumer.rs:173-231"]
    C -->|"task_semaphore.acquire_owned().await<br/>consumer.rs:193 (在 select! 循环体内、spawn 之前)"| D{"已持有许可的<br/>process() 任务数 < max_tasks(5)?"}
    D -->|否| E["★消费循环阻塞在 acquire<br/>不再 poll consumer.next()→lapin 缓冲填满→TCP 流控→Broker 停推"]
    D -->|是| F["JoinSet.spawn 处理任务<br/>许可随任务移动 (_permit), 覆盖 Mongo/LLM/MySQL/发布全程"]
    F --> G["每个 LLM 调用:<br/>llm_semaphore.acquire()<br/>client.rs:52-56"]
    G -->|"许可在整个重试+退避期间都持有<br/>(client.rs:52 的 _permit 到函数结束才释放)"| H{"在途 HTTP 调用数 < max_llm_requests(10)?"}
    H -->|否| I["★任务阻塞在 LLM 许可上<br/>任务许可继续被占→间接顶住 task_semaphore"]
    H -->|是| J["reqwest HTTP 调用 (timeout=120s)"]
    F --> K["MySQL 连接池 max_connections=20<br/>mysql.rs:17-20 (批量写入瞬时占用 1 条)"]
```

背压传导链（全部为代码中真实存在的机制）：

1. **Broker 层**：`basic_qos(prefetch_count=10)`（[consumer.rs:97-99](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L97-L99)），`BasicQosOptions::default()` 的 `global=false`，即单 channel 预取 10；超出部分留在 durable 队列。
2. **任务层**：`task_semaphore`（5）。许可在**消费循环体内、spawn 之前**获取（[consumer.rs:193-205](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193-L205)），获取动作本身不在 `tokio::select!` 分支内——5 个任务在途时，消费协程直接停在 `acquire_owned().await`，不再从 `consumer.next()` 取消息。许可 move 进 spawn 的任务（[consumer.rs:210-211](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L210-L211)），**覆盖 Mongo 查询、全部 LLM 调用、MySQL 写入、下游发布的整个生命周期**。
3. **LLM 层**：`llm_semaphore`（10）在每次 `generate()` 入口获取（[client.rs:52-56](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L52-L56)），且 `_permit` 跨越重试退避的 `sleep`（[client.rs:65-75](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L65-L75)）——慢调用/重试调用会长时间占用名额。任务内部所有 LLM 调用完全串行（scene 串行、storyboard 串行、提示词串行），因此 5 个任务最多同时产生 5 个在途 HTTP 调用；**在出厂配置下（5 < 10）LLM 信号量永远不会阻塞**，只有把 `max_llm_requests` 调到小于有效并发调用数时它才成为约束层。
4. **连接池层**：MySQL 池 `max_connections=20`（[mysql.rs:17-20](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L17-L20)），每个任务批量写入瞬时借 1 条；5 个任务不可能打满（健康检查也会借池连接，[mysql.rs:101-103](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L101-L103)）。

传导效果：LLM 变慢/持续重试 → LLM 许可被长期占满 → 任务耗时拉长 → task 许可被占满 → 消费循环停在 `acquire_owned` → lapin 消费者缓冲填满 → Broker 端该 channel 未 ACK 数达到 prefetch 10 → 消息留在 durable 队列等待。**没有快速失败/熔断/任务级超时**，积压只体现为队列深度和端到端延迟增长。

---

## 5. ACK / NACK 与 Broker 处置语义（代码事实 + lapin 2.5.5 核对）

代码侧事实：

- 消费以手动确认模式开启：`BasicConsumeOptions { no_ack: false, .. }`（[consumer.rs:112-122](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L112-L122)）。
- 成功：`basic_ack(tag, BasicAckOptions::default())`（[consumer.rs:217](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L217)），`multiple=false`（单条确认）。
- 失败：`basic_nack(tag, BasicNackOptions { requeue: false, .. })`（[consumer.rs:223-228](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L223-L228)）；反序列化失败同样 `requeue: false`，且该 nack 的返回值被 `let _` 直接丢弃（[consumer.rs:183-186](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L183-L186)）。
- ACK/NACK 的错误**只打日志、不重试、不补偿**（[consumer.rs:217-219](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L217-L219)、[consumer.rs:223-228](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L223-L228)）。

**确认帧返回结果的不确定性（关键）**：AMQP 0-9-1 中 `basic.ack`/`basic.nack` 是**单向方法，Broker 不返回 Ack-Ok/Nack-Ok 应答**；lapin 中这两个方法在 `src/generated.rs` 内通过 `send_method_frame(method, resolver, None)` 发出（`expected_reply = None`），Future 在帧被 IO 管线接收/写出时即完成，不等待任何 Broker 回执。因此：

- `basic_ack`/`basic_nack` 返回 **Err**：本地视角是「确认帧未能通过健康连接写出」（channel 未连接时直接返回 `InvalidChannelState`；或连接已死、帧被 io_loop 的 `clear_serialized_frames` 标记为未发出），但帧也可能已部分写入 socket，**Broker 也可能在断连前恰好处理了该确认**。两种结局客户端无法区分：
  1. Broker 未处理 → 消息仍为 unacked → 连接关闭后 Broker requeue（重投）；
  2. Broker 断连前已处理 → 消息已被确认（ACK 删除 / NACK 丢弃）→ **不会重投**。
- 即使返回 **Ok**，也只代表帧已写向本地 socket，不构成「Broker 已处理」的证明；健康连接下基本可靠，但网络断裂窗口内同样存在不确定性。
- 反序列化失败路径（F0）的 nack 结果被 `let _` 丢弃（[consumer.rs:183](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L183)）：若该 nack 也未送达 Broker，消息保持 unacked 并在连接关闭后重投，重连后会**再次反序列化失败、再次 nack**，直到某次 nack 被 Broker 处理（或消息进入 Broker 侧策略 DLX）。
- 队列声明参数只有 `durable: true`，**没有任何 `x-dead-letter-exchange` 等 DLX 参数**（[consumer.rs:101-110](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L101-L110)、[producer.rs:25-34](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L25-L34)）；全仓库无 DLX/死信相关声明。
- 生产者**从未调用 `confirm_select`**（全仓库检索确认仅 [producer.rs:51](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L51) 一处 `basic_publish`），`BasicPublishOptions::default()` 的 `mandatory=false`；消息 `delivery_mode=2` 持久化（[producer.rs:56-58](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L56-L58)）。

lapin 2.5.5（[Cargo.lock](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/Cargo.lock#L1464-L1465)）源码核对结论：

- **未启用 publisher confirms 时**，`basic_publish` 返回的 `PublisherConfirm` 由 `PublisherConfirm::not_requested` 构造，其内部 promise 预置 `Ok(Confirmation::NotRequested)`，第二次 `.await` 立即成功，**不等待 Broker 任何确认**（lapin `src/publisher_confirm.rs`；`src/channel.rs` 中 `before_basic_publish` 仅在 `status.confirm()` 为真时注册 pending confirm）。即 [producer.rs:60-61](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L60-L61) 的 `.await?.await?` 只保证帧已交给 IO 层写出，不保证 Broker 收到/路由/落盘。
- **`basic_publish` 返回结果的两种解读**（无 confirms 时代码无法区分）：
  - 返回 **Ok**：帧已被 lapin IO 层写出，但 Broker 是否收到、是否已路由入 durable 队列并落盘，没有任何回执；Broker 在帧到达前崩溃/网络丢帧时消息静默丢失。
  - 返回 **Err**：两种可能——(A) 帧在本地即被判定为未发出（连接已死、channel 错误，`io_loop` 不会向新连接补发帧），**Broker 从未收到**；(B) 帧实际已写出且 Broker 已收到并入队（持久消息 + durable 队列），但连接在客户端得到任何反馈前中断，客户端同样只看到 Err。[processor.rs:88-94](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L88-L94) 对发布错误一律按失败处理（→ NACK），但这两种结局对系统状态的含义完全不同（见 F5）。
- **lapin 2.5.5 没有自动重连**：全部源码无 reconnect 逻辑；IO 出错时 `io_loop` 调 `critical_error`——停止 io loop、把所有 channel 置为连接错误、未发出的帧 promise 全部以错误返回（lapin `src/io_loop.rs`）。`Connection::restore(topology)` 存在但需应用层手动调用，本服务从未调用。
- 推论：消费者侧靠应用层重连循环恢复（[consumer.rs:50-90](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L50-L90)，指数退避 [consumer.rs:132-141](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L132-L141)）；**生产者侧没有任何重连/重建逻辑**，其连接死后 `publish_completion` 会持续返回错误，直到进程重启。

Broker 对未确认消息的处置（AMQP 标准行为，结合上述代码）：连接关闭（进程崩溃、kill、网络断裂、重连丢弃旧连接）时，**Broker 仍认为处于 unacked 状态的投递**会由 Broker 自动 requeue 给其他消费者（或重连后的同一队列）→ 投递语义为 **at-least-once**。注意前提是「Broker 未处理该确认」：若 ACK/NACK 帧在断连前已被 Broker 处理，消息不会重投——而客户端无法从 ACK/NACK 的返回值判定这一点（见本节「确认帧返回结果的不确定性」）。因此「连接关闭 → 消息必然重投」只对**从未成功发出确认帧**的情形成立（典型：进程在调用 ACK 之前崩溃）。

---

## 6. 失败场景矩阵

图例：「已落库」= MySQL 已 COMMIT 可见；「下游」= `media_task_out` 是否产生消息；「Broker 处置」= `media_task_in` 中该消息的最终命运；「重投」= 消息被再次投递后的结果；「幂等」= 现有代码是否能安全承受重复执行。

| 编号 | 失败点 | 当时已生成/已写入的数据 | 下游消息 | Broker 最终处置 | 再次投递后的结果 | 现有幂等保障 |
|---|---|---|---|---|---|---|
| F0 | 消息反序列化失败（[consumer.rs:179-188](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L179-L188)） | 无 | 无 | 尝试 `nack(requeue=false)`，返回值被 `let _` 丢弃；nack 成功则消息丢弃（无 DLX 声明，进死信与否取决于 Broker 侧策略）；**nack 若未送达 Broker，消息保持 unacked，连接关闭后重投并再次反序列化失败**（见第 5 节） | 仅当 nack 未被 Broker 处理时重投；重投后仍会失败、再次 nack，直到某次 nack 生效 | 不涉及（毒消息循环无退避、无计数） |
| F1 | Mongo 查询失败 / 剧本不存在 / scenes 为空（[mongo.rs:40-58](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mongo.rs#L40-L58)、[processor.rs:46-52](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L46-L52)） | 无 LLM 调用、无落库 | 无 | `nack(requeue=false)` 丢弃 | 不自动重投；人工重发时 Mongo 为只读，重复执行安全 | Mongo 只读天然幂等；但任务永久丢失 |
| F2 | 场级 LLM 失败（video/multi_view，重试耗尽或 4xx/解析错误不可重试）（[scene.rs:48-54](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L48-L54)、[scene.rs:82-88](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L82-L88)） | 之前 scene 的提示词、当前 scene 已成功的 video_prompt **仅在内存**，全部丢弃；MySQL 无任何行 | 无 | `nack(requeue=false)` 丢弃 | 不自动重投；人工重发会**重新计费全部 LLM 调用**，因无落库所以不产生重复行 | 无重复行风险（无写入），但已花费的 LLM 成本不可恢复 |
| F3 | 分镜中途失败（[storyboard.rs:75-113](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L75-L113)） | 成功类型行 + **恰好 1 条** status=1 失败行；被跳过的后续类型**无行**（连失败标记都没有）；与全场数据同批提交 | **照常发布**（任务返回 Ok） | `basic_ack` 正常确认 | 不重投 | 不涉及；但下游收到「完成」时数据不完整（见风险 R3） |
| F4 | MySQL 批量写入失败（[mysql.rs:31-92](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L31-L92)、[processor.rs:79-85](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L79-L85)） | 全部提示词已在内存；事务**未 COMMIT**——早返回时 `tx` drop 触发回滚，MySQL 无可见行 | 无（发布在写入之后） | `nack(requeue=false)` 丢弃 | 不自动重投；人工重发时事务已回滚、无重复行 | 单事务原子性保证全有或全无；但** COMMIT 结果不明**（网络分区时服务端可能已提交）属例外 |
| F5 | 下游发布失败（[producer.rs:45-65](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L45-L65)、[processor.rs:88-94](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L88-L94)） | **MySQL 已 COMMIT，全部行可见** | 两种可能（无 confirms，代码无法区分，见第 5 节）：(A) Broker 从未收到 → 下游无消息；(B) Broker 已收到入队但客户端报错 → 下游已有 1 条 | 代码按失败处理 → 尝试 `nack(requeue=false)`；nack 被 Broker 处理则源消息丢弃 | 无自动重投。人工重发时：(A) → 重复 MySQL 行 + 1 条下游；(B) → 重复 MySQL 行 + **第 2 条**下游；两种情况下游都无法仅靠消息内容去重（消息体只有 task_id） | **无幂等**：纯 INSERT 无唯一键（见 R1/R2）；(A) 为数据孤儿，(B) 为状态分叉 |
| F6 | ACK 返回错误（process 已 Ok）（[consumer.rs:217-219](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L217-L219)） | MySQL 已提交；下游消息状态见 F5（发布在 ACK 之前） | 发布若成功则下游已有 1 条（发布是否真成功同样存在 F5 的不可区分性） | ACK 错误仅 log，代码不重试。Broker 侧两种可能：①断连前未处理该 ACK → 消息保持 unacked，连接关闭后 requeue；②断连前已处理 → 消息已确认，**不重投**。客户端无法区分 | 若被重投（情形①）：整条链路重跑 → 重复 LLM 调用、重复行、下游再多 1 条；若未重投（情形②）：无重复，但也没有任何补偿/对账记录 | **无幂等**（一旦重投即重复，见 R1） |
| F7 | NACK 返回错误（process 已 Err）（[consumer.rs:223-228](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L223-L228)） | 同 F1/F2/F4/F5 各自的写入状态 | 视失败点而定（F5 类场景下同样不可区分） | NACK 错误仅 log。Broker 侧两种可能：①未处理 → 消息保持 unacked，连接关闭后 requeue；②已处理 → 消息已丢弃，**不重投** | 若被重投（情形①）：任务被再次执行——原因为瞬时（如 MySQL 重启）时这次可能成功落库发布；若故障持续则再次失败、再次尝试 nack（nack 持续失败时可能跨重连反复重投） | 取决于失败点：Mongo 只读（F1）/无写入（F2）类重投安全；F4 类有 COMMIT 结果不明例外；F5 类重投无幂等保护 |

> 矩阵附注：F1/F2/F4 中「nack 丢弃」以确认帧被 Broker 处理为前提；若 nack 调用返回错误或连接在 Broker 处理前断开，适用 F7 的两可情形。F3 的「`basic_ack` 正常确认」同理：ack 报错时适用 F6。只要进程在调用 ACK/NACK **之前**崩溃（6.1 的 W0-W4），消息必然保持 unacked 并由 Broker 重投；不确定性只存在于「确认帧已发出但处理结果未知」的窗口。

### 6.1 进程在关键步骤间崩溃（kill -9 / 断电 / OOM / 强制超时杀容器）

W0-W4 的共同特征是 **ACK 调用尚未发生**（ACK 在 `process()` 返回后才执行，[consumer.rs:214-219](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L214-L219)），消息必然保持 unacked，Broker 在连接断开后**一定 requeue**（at-least-once 的确定性部分）。W5 是「确认帧已发出但处理结果未知」的窗口，结论不确定。按崩溃窗口：

| 窗口 | MySQL 状态 | 下游消息 | 重投后结果 |
|---|---|---|---|
| W0：Mongo 查询 / 任意 LLM 调用期间（写入前） | 无行 | 无 | 全链路重跑；无重复行；LLM 重新计费、内容可能与首次不同 |
| W1：部分 scene 已完成、批量写入前 | 无行（仅内存） | 无 | 同 W0 |
| W2：事务进行中（已执行部分 chunk INSERT、未 COMMIT，[mysql.rs:39-76](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L39-L76)） | 连接断开后 MySQL 回滚未提交事务，无可见行 | 无 | 干净重跑，无重复 |
| W3：COMMIT 之后、`publish_completion` 之前 | **全部行已可见** | 无（发布尚未成功） | 重跑产生**重复行**；下游消息由重跑的进程发布 1 次 |
| W4：`basic_publish` 帧已发出、ACK 之前 | 全部行已可见 | **不确定**：帧可能已到达 Broker（1 条），也可能未到达（0 条）——无 confirms 无法判定 | 重跑必然产生**重复行**；下游累计 1 或 2 条（取决于首跑发布帧是否实际到达 Broker） |
| W5：ACK 帧已发出、Broker 是否处理未知时断连 | 全部行已可见 | 同 W4，1 或 0 条 | **两可**：Broker 未处理 ACK → 同 W4（重投、重复行）；Broker 断连前已处理 → 消息已确认删除，**不重投、无重复**。客户端无法事后判定处于哪一种（见第 5 节） |

### 6.2 优雅关闭（SIGTERM/SIGINT）的真实行为

- 信号处理 [main.rs:100-104](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L100-L104) → watch 通知；消费循环退出 `select!` 后，**先 drain JoinSet 中全部在途任务**（[consumer.rs:246-252](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L246-L252)），旧连接保持到 drain 结束（`_conn` 存活于 [consumer.rs:93-129](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L93-L129)），在途任务仍可在旧 channel 上完成 ACK/NACK。
- 已被 Broker 推送、仍滞留在 lapin 消费者缓冲中未 spawn 的消息：未 ACK，连接关闭后 Broker requeue。
- 两个真实缺口：
  1. **获取任务许可的 await 在 `select!` 之外**（[consumer.rs:193](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L193)）：5 个任务在途时收到关闭信号，消费循环要等某个任务释放许可、spawn 完下一条后才会回到 `select!` 观察到关闭。
  2. **drain 没有时限**：单个任务最坏耗时 = 多次 LLM 调用 ×（HTTP 超时 120s × 4 次尝试 + 退避），可达数十分钟；容器编排若在宽限期后 SIGKILL（docker-compose `stop` 默认 10s），则退化为 6.1 的崩溃语义（W0-W4 取决于当时窗口）。
- 重连路径同样先 drain（[consumer.rs:251](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L251) 在 `Shutdown` 与 `Reconnect` 两个出口都执行）：若旧连接已死（`Reconnect("consumer stream closed")` / `"delivery error"`，[consumer.rs:233-240](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L233-L240)），drain 期间在途任务的 ACK/NACK 会在已失效 channel 上尝试并报错（仅 log）。这些消息大概率被 Broker 判为 unacked 并在关闭旧连接后 requeue 到新连接 → 重复处理（同 F6）；但不能排除确认帧已在断连前被 Broker 处理的情形（见第 5 节、F6/F7），因此「重连后必然重投」不成立，需以重连后 MySQL 行数/下游消息数的实测为准。

---

## 7. 幂等性评估

| 环节 | 是否幂等 | 代码依据 |
|---|---|---|
| Mongo 读取 | 是（只读） | [mongo.rs:40-58](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mongo.rs#L40-L58) 只有 `find_one` |
| LLM 调用 | 否（非确定性，重复调用重新计费、内容可能不同） | [client.rs:51-163](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L51-L163) 无缓存/去重 |
| MySQL 写入 | **否** | [mysql.rs:40-53](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L40-L53) 为纯 `INSERT INTO tb_media_prompt ... VALUES`；表结构 [schema.sql:9-27](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/sql/schema.sql#L9-L27) 只有自增主键 `id` 和非唯一索引 `idx_task_id`、`idx_task_scene`，**没有 `(task_id, scene_index, storyboard_index, prompt_type)` 唯一约束**，也无 `ON DUPLICATE KEY UPDATE`/`INSERT IGNORE`/前置 DELETE |
| 下游发布 | **否**（消息无 attempt/run 标识，重复发布内容完全相同） | [producer.rs:45-65](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L45-L65)；消息体 [script.rs:32-35](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/script.rs#L32-L35) |
| 任务状态记录 | 不存在 | 全仓库无任务级状态表/状态机；`failed_storyboards` 仅出现在日志字段（[processor.rs:75](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L75)），不持久化 |
| 消费确认 | at-least-once（附带第 5 节所述不确定窗口） | `no_ack=false`；进程在 ACK 前崩溃时消息必然 requeue；ACK/NACK 报错时是否 requeue 无法从客户端判定（见第 5 节） |

结论：**整条链路没有任何幂等键或去重机制**。一旦消息被实际重投（F6/F7 情形①、W3/W4，以及重连 drain 中未被确认的消息），就会产生重复行与重复下游消息；重复行内容还可能因 LLM 非确定性而互不相同。反之，若 Broker 在断连前已处理确认，则消息不会重投、也不会重复——代码无法控制也无法观测落在哪一边。

---

## 8. 三个最可能造成重复写入 / 任务丢失 / 部分结果误判成功的风险

### R1（重复写入 + 重复下游消息）：at-least-once 重投 × 无唯一键的纯 INSERT

**代码链条**：

1. 写入用纯 INSERT，无唯一约束：[mysql.rs:40-53](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L40-L53) + [schema.sql:24-26](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/sql/schema.sql#L24-L26)。
2. 成功路径顺序为「COMMIT → 发布 → ACK」，ACK 失败仅 log：[processor.rs:79-94](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L79-L94)、[consumer.rs:217-219](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L217-L219)。
3. 进程在 ACK **调用之前**崩溃/被杀（W3/W4）时消息必然重投；ACK 调用返回错误时是否重投不确定（F6），但两种结局下代码都没有幂等保护（第 5 节）。

**可复验时间线（按日志锚点控制窗口；重复行的可判定部分与不可判定部分分开）**：

```
t0  向 media_task_in 投递 task_id=T（1 scene × 2 storyboards，正常应 12 行）
t1  消费、LLM 全部成功，日志出现 "Batch inserted prompt results"（mysql.rs:78-89）
    —— 此刻事务已 COMMIT，12 行对后续会话可见，且 ACK 必然还未发出
    （ACK 在 process() 返回后才执行，consumer.rs:214-219）
t2  在日志 "Task completed successfully, ACKing"（consumer.rs:216）出现之前，
    docker kill -9 media-prompt-backend
    —— 该窗口内 ACK 未调用，消息必然保持 unacked；窗口外（已 ACK）则不重投
t3  Broker 检测连接断开，将该消息 requeue
t4  后端重启（docker-compose restart: unless-stopped 会自动拉起）后消息重新投递
t5  全链路重跑：再次 LLM 调用、再次 INSERT 12 行、再次发布完成消息
t6  结果判定：
    - MySQL：SELECT COUNT(*) FROM tb_media_prompt WHERE task_id=T;
      命中窗口时为 24（12+12，重跑落库确定性发生）；未命中（t2 太晚、已 ACK）则为 12
    - media_task_out：命中窗口时为 1 或 2 条——
      首跑发布帧若在 kill 前已到达 Broker 则为 2 条，未到达则为 1 条；
      无 publisher confirms，该数量无法从后端日志预知，必须实测
```

复验注意事项（对应第 12 节方案 2/8）：t2 的窗口只有「COMMIT 日志」到「ACKing 日志」之间（含一次下游发布的网络往返），单次试验可能落空；建议用不同 task_id 循环多次试验，**以「某一次试验出现行数 > 12」作为机制成立的判据**，不要在单轮试验中硬断言 24 行/2 条消息。此外现有 e2e 断言 `total >= expected_total`（[e2e_full_test.sh:324](file:///Users/huwenjie/项目/gsb/gsb-00412/scripts/e2e_full_test.sh#L324)）用的是 `>=`，**重复行不会让该断言失败**，即此风险在现有测试中不可见。

### R2（任务丢失 / 孤儿数据）：所有处理错误一律 `nack(requeue=false)` 且无 DLQ；生产者连接死后不恢复

**代码链条**：

1. 任何 `process()` 错误都走 `basic_nack(requeue=false)`（[consumer.rs:221-229](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L221-L229)）；队列声明无 DLX 参数（[consumer.rs:101-110](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L101-L110)）。瞬时故障（MySQL 短暂不可用、网络抖动、LLM 429 被当作不可重试——[client.rs:203-210](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L203-L210)）与永久故障（剧本不存在）被同等对待，消息直接丢弃，无重试、无死信、无告警。
2. 「先写库后发消息」：发布失败时 MySQL 已 COMMIT（[processor.rs:79-94](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L79-L94)），源消息随后被 NACK 丢弃。结局 (A)（Broker 未收到发布帧）→ 数据孤儿、下游永远等不到完成通知；结局 (B)（Broker 已入队，见 F5）→ 下游可能收到完成通知，但源任务消息同样已被丢弃；两种结局都没有自动重试或对账。
3. 生产者无重连：消费者有重连循环（[consumer.rs:50-90](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs#L50-L90)）而 `MqProducer` 连接只在启动时建立一次（[main.rs:53](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs#L53)、[producer.rs:21-42](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L21-L42)）；lapin 2.5.5 不自动重连 → Broker 重启后生产者永久瘫痪，而进程不退出、容器 `restart` 策略不触发（docker-compose 中 backend 无 healthcheck，[docker-compose.yml:60-79](file:///Users/huwenjie/项目/gsb/gsb-00412/docker-compose.yml#L60-L79)）。

**可复验时间线（变体 A：瞬时 MySQL 故障丢任务）**：

```
t0  docker stop media-prompt-mysql
t1  向 media_task_in 投递 task_id=T1
t2  LLM 全部成功（demo 配置走本地 mock-llm），batch_insert_prompts 报错
    日志 "MySQL batch insert failed"（processor.rs:83）→ "Task failed, NACKing (no requeue)"（consumer.rs:222）
t3  消息被丢弃（无 DLX）；队列深度回到 0
t4  docker start media-prompt-mysql，等待恢复
t5  SELECT * FROM tb_media_prompt WHERE task_id=T1; → 永远 0 行；media_task_out 无消息
    任务 T1 永久消失，除日志外无任何痕迹
```

**可复验时间线（变体 B：Broker 重启后生产者永久失效，批量制造孤儿数据）**：

```
t0  docker restart media-prompt-rabbitmq（e2e 脚本第 395 行就有此操作）
t1  消费者重连成功（日志 "Consumer session ended, reconnecting" 后恢复）
    生产者连接已被 lapin 判死，无任何重建逻辑
t2  投递 task_id=T2
t3  处理成功、MySQL COMMIT；publish_completion 返回 Err
    日志 "Failed to publish completion message"（processor.rs:92）→ 尝试 NACK(requeue=false)
t4  MySQL 中有 T2 的全部行（确定性）。media_task_out 中 T2 消息是否存在需实测：
    - 结局 (A)（最可能）：lapin 在死连接上直接拒绝帧、io_loop 不补发 → 下游 0 条；
    - 结局 (B)（不可排除）：帧已写出且 Broker 已入队，客户端随后才观测到连接错误
      → 下游已有 1 条（无 confirms，代码无法区分 A/B，见第 5 节 F5）。
    无论 A/B，源消息经 NACK 后都不会自动重投（NACK 若未被 Broker 处理则按 F7 两可）。
t5  此后每个任务重复 t3-t4：行不断落库、源消息不断被 NACK 丢弃；
    结局 (A) 下下游永远收不到通知，结局 (B) 下下游可能收到「完成」但源消息仍被丢弃，
    两种结局都没有自动重试或对账
t6  docker restart media-prompt-backend 后新任务恢复正常；
    t2-t5 间的源任务消息已被 NACK（不重投），孤儿行无法被自动追溯
```

### R3（部分结果被误判成功）：分镜失败被吞、跳过类型无行、空内容算成功、完成消息无状态

**代码链条**：

1. 分镜失败不传播：[storyboard.rs:117-121](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L117-L121) 返回 `StoryboardResult`；processor 只把失败数写日志（[processor.rs:67](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L67)、[processor.rs:96-101](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L96-L101)），随后照常 `publish_completion` 并返回 Ok → ACK。
2. 被跳过的提示词类型**连 status=1 的行都没有**，只有 `warn!` 日志（[storyboard.rs:100-110](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs#L100-L110)）；下游无法区分「跳过」与「数据丢失」。
3. 完成消息只有 `task_id`（[producer.rs:46](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L46)），不携带 `failed_storyboards`。
4. LLM 返回空内容被当作成功（[client.rs:83-113](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs#L83-L113)、[types.rs:111-116](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L111-L116)）→ status=0、`prompt_content=''`。

**可复验时间线**（注意请求序号：每个 scene 的 LLM 请求严格按
①video_prompt ②multi_view_prompt ③text_to_image ④spatial_composition_drawing
⑤fusion_image ⑥sound_effect ⑦special_effect 顺序发起，[scene.rs:34-129](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs#L34-L129)、[prompt.rs:31-39](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs#L31-L39)）：

```
试验一（第 3 次请求失败 → text_to_image 失败）：
t0  将 llm.base_url 指向桩服务：前 2 次请求返回 200 正常内容，第 3 次起返回 HTTP 500
    （max_retries 内重试同样 500 → 重试耗尽）
t1  投递 task_id=T3a（1 scene × 1 storyboard，正常应 7 行：2 场级 + 5 分镜级）
t2  video_prompt、multi_view_prompt 成功；第 3 次请求 text_to_image 失败：
    写入 1 条 text_to_image 的 status=1 行；
    spatial_composition_drawing/fusion_image/sound_effect/special_effect 四类仅 warn 跳过、无行
t3  事务 COMMIT（实际 3 行：2 条 status=0 + 1 条 status=1）；
    "Published completion message"；basic_ack
t4  下游收到 {"task_id":T3a}，判定任务完成
t5  SELECT prompt_type,status FROM tb_media_prompt WHERE task_id=T3a;
    → video_prompt/multi_view_prompt 为 status=0；text_to_image 为 status=1；
      spatial/fusion/sound/special 四类无任何记录；
      完成消息里没有失败信息，ACK 已确认，缺失的提示词永远不会被重试

试验二（第 4 次请求失败 → spatial_composition_drawing 失败）：
t0' 桩服务：前 3 次请求 200 正常内容，第 4 次起返回 HTTP 500
t1' 投递 task_id=T3b
t2' video/multi_view/text_to_image 三次成功；第 4 次请求
    spatial_composition_drawing 重试耗尽后失败：写入 1 条 status=1 行；
    fusion/sound/special 三类仅 warn 跳过、无行
t3' 事务 COMMIT（实际 4 行：3 条 status=0 + 1 条 status=1）；正常发布并 ACK
t5' SELECT：video/multi_view/text_to_image 为 status=0，
    spatial_composition_drawing 为 status=1，fusion/sound/special 三类无记录

空内容变体：桩对所有请求返回 200 但 choices 为空（OpenAI 适配器解析出空串）
    → 7 行全部 status=0 且 prompt_content=''，日志只有
    "LLM response content is empty"（client.rs:84-90），下游收到「成功」。
```

---

## 9. 次要观察（供参考，均有代码依据）

- **健康检查可能毒化生产者 channel**：`/readyz` 依赖检查中的下游队列检查复用生产者 channel 做 passive declare（[state.rs:137](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/state.rs#L137)、[producer.rs:68-80](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs#L68-L80)）；若队列缺失导致 channel 级错误，该 channel 永久不可用（而 RabbitMQ/Mongo 等检查都新建连接，[state.rs:187-205](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/state.rs#L187-L205)）。
- **场级失败丢弃已付费成果**：批量写入在全部 scene 之后（[processor.rs:64-85](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs#L64-L85)），第 N 个 scene 场级失败会丢弃前 N-1 个 scene 的全部 LLM 结果。
- **`sound_effect`/`special_effect` 的提示词文本不依赖** text_to_image 等前序分镜产物（[types.rs:325-346](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs#L325-L346)），但仍被顺序短路跳过——跳过规则是控制流层面的，不是提示词依赖层面的。
- demo 配置 `max_retries: 1` 且指向本机 mock-llm（[config.demo.yaml:18-25](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.demo.yaml#L18-L25)）；生产配置 `max_retries: 3`（[config.yaml:18-25](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.yaml#L18-L25)）。

---

## 10. 实际查看的文件

本仓库源码（全部逐行阅读）：

- [backend/src/main.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/main.rs)
- [backend/src/config.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/config.rs)
- [backend/src/error.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/error.rs)
- [backend/src/task/processor.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/processor.rs)
- [backend/src/task/scene.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/scene.rs)
- [backend/src/task/storyboard.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/storyboard.rs)
- [backend/src/task/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/task/mod.rs)
- [backend/src/mq/consumer.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/consumer.rs)
- [backend/src/mq/producer.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/producer.rs)
- [backend/src/mq/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/mq/mod.rs)
- [backend/src/db/mongo.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mongo.rs)
- [backend/src/db/mysql.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs)
- [backend/src/db/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mod.rs)
- [backend/src/llm/client.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/client.rs)
- [backend/src/llm/types.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/types.rs)
- [backend/src/llm/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/llm/mod.rs)
- [backend/src/model/prompt.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/prompt.rs)
- [backend/src/model/script.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/script.rs)
- [backend/src/model/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/model/mod.rs)
- [backend/src/server/mod.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/mod.rs)
- [backend/src/server/handler.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/handler.rs)
- [backend/src/server/state.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/state.rs)
- [backend/src/server/rate_limit.rs](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/server/rate_limit.rs)
- [backend/sql/schema.sql](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/sql/schema.sql)
- [backend/config/config.yaml](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.yaml)
- [backend/config/config.demo.yaml](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/config/config.demo.yaml)
- [backend/Cargo.toml](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/Cargo.toml)、[backend/Cargo.lock](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/Cargo.lock)（lapin 2.5.5、sqlx 0.7.4、mongodb 2.8.2、reqwest 0.11.27、tokio 1.49.0）
- [docker-compose.yml](file:///Users/huwenjie/项目/gsb/gsb-00412/docker-compose.yml)
- [scripts/e2e_full_test.sh](file:///Users/huwenjie/项目/gsb/gsb-00412/scripts/e2e_full_test.sh)（仅作行为参照，断言逻辑已引用）

外部库源码（为核实框架语义而下载阅读，非本仓库代码）：

- lapin 2.5.5：`src/channel.rs`（`before_basic_publish`、`send_method_frame_with_body`、`send_method_frame`）、`src/generated.rs`（`basic_ack`/`basic_nack` 以 `expected_reply=None` 单向发出、`InvalidChannelState` 早退）、`src/publisher_confirm.rs`（`not_requested` / `Confirmation::NotRequested`）、`src/io_loop.rs`（`critical_error` 无重连、`clear_serialized_frames`）、`src/connection.rs`（`restore` 需手动调用）、`src/configuration.rs`。

未逐行阅读但确认无关：`docs/project_design.md`、`README.md`（按要求未作为代码事实依据）。

---

## 11. 无法从代码确认的事项

1. **Broker 侧策略**：`media_task_in` 是否被运维配置了 DLX/DLQ、队列 TTL、最大长度；`nack(requeue=false)` 后消息是被丢弃还是进入策略死信，代码不可见（代码自身未声明任何 DLX）。
2. **`media_task_out` 的消费者**：下游服务是否存在、是否幂等、如何处理重复完成消息，不在本仓库内。
3. **发布与确认的回执缺失**：①publisher confirms 未启用，`basic_publish` 返回成功/失败都不能对应 Broker「已入队落盘」或「未收到」的确定结论（Broker 崩溃/网络断裂窗口）；②`basic.ack`/`basic.nack` 是 AMQP 单向方法、无 Broker 应答，确认帧返回 Err（或断连窗口内发出）时消息到底已被确认还是会被重投，应用代码事后无法判定。两类不确定性均无日志或对账可查。
4. **COMMIT 结果不明场景**：`tx.commit()` 因网络错误返回 Err 时 MySQL 服务端是否已提交（[mysql.rs:76](file:///Users/huwenjie/项目/gsb/gsb-00412/backend/src/db/mysql.rs#L76)），应用层无法区分；sqlx 0.7 在 Transaction drop 时发起异步回滚，但对已提交事务无效。
5. **MongoDB 侧**：`scripts` 集合 `task_id` 字段是否有唯一索引、是否存在同一 `task_id` 多文档（`find_one` 只取第一条）；剧本数据由谁写入、消息由谁投递，均不在本仓库。
6. **部署拓扑**：是否多副本消费同一队列、停止宽限时间（SIGTERM 到 SIGKILL 的时长）、是否有外部任务表/对账系统。
7. **LLM 提供方真实行为**：429/5xx 的实际返回形态、空 choices 的出现概率；代码按 HTTP 状态码分类（429 不重试）。
8. **优雅关闭 drain 的实际时长**与编排宽限期的关系，取决于部署环境。

---

## 12. 最小验证方案（不改业务代码）

以下方案均可在 [docker-compose.yml](file:///Users/huwenjie/项目/gsb/gsb-00412/docker-compose.yml) 环境用 [scripts/e2e_full_test.sh](file:///Users/huwenjie/项目/gsb/gsb-00412/scripts/e2e_full_test.sh) 的既有手段（seed/publish/查询）复现：

1. **基线计数**：seed 1 scene × 2 storyboards（参照 [e2e_full_test.sh:270-297](file:///Users/huwenjie/项目/gsb/gsb-00412/scripts/e2e_full_test.sh#L270-L297)）→ 投递 → 断言 MySQL 12 行 status=0、`media_task_out` 1 条消息。
2. **验证 R1（重复写入；窗口不可精确控制，以多次试验命中为准）**：每次试验用新 task_id 按基线 seed/投递；监控后端日志，一旦出现 `Batch inserted prompt results` 且**尚未**出现 `Task completed successfully, ACKing`，立即 `docker kill -9 media-prompt-backend`；待容器自动重启、消息重投并处理完成后查询：
   - 命中窗口（ACK 未发出，消息必然重投）：`tb_media_prompt` 该 task_id 行数为 12 的整数倍且 >12（典型 24）→ 证明重复写入；
   - 未命中（kill 晚于 ACK）：仅 12 行，该轮试验无效，换新 task_id 重试；
   - `media_task_out` 中该 task_id 的消息数命中时为 **1 或 2 条**（取决于首跑发布帧是否到达 Broker），记录实测值即可，不要硬断言 2 条。
   判据为「至少一轮试验出现 >12 行」，而非每轮固定 24 行/2 条。
3. **验证 R2 变体 A（瞬时故障丢任务）**：`docker stop media-prompt-mysql` → 投递任务 → 观察日志 `MySQL batch insert failed` 与 `NACKing (no requeue)` → 启动 MySQL → 查询该 task_id 永远 0 行、队列深度为 0。
4. **验证 R2 变体 B（生产者不重连）**：`docker restart media-prompt-rabbitmq` → 等消费者重连成功（`Started consuming messages`）→ 投递新任务 → 观察：日志出现 `Failed to publish completion message` 且 `tb_media_prompt` 已有该 task_id 的行；`media_task_out` 预期 0 条（结局 A，lapin 死连接不发帧），但必须实际查询核对——若为 1 条则对应结局 B（帧已入队但客户端报错），两者均符合机制且源消息都不重投（队列无残留、MySQL 无重复行）；最后 `docker restart media-prompt-backend` 确认新任务恢复正常。
5. **验证 R3（部分成功；按请求序号分两个子试验）**：用 HTTP 桩替换 `llm.base_url`（`simple_text_json`/OpenAI 适配器均可）：
   - 子试验 a：桩第 1-2 次请求返回 200、第 3 次起返回 500 → **text_to_image** 失败：库中 3 行（video/multi_view 为 status=0，text_to_image 为 status=1），spatial/fusion/sound/special 四类无行；
   - 子试验 b：桩第 1-3 次返回 200、第 4 次起返回 500 → **spatial_composition_drawing** 失败：库中 4 行（video/multi_view/text_to_image 为 status=0，spatial 为 status=1），fusion/sound/special 三类无行；
   - 两个子试验中任务都照常发布完成消息并 ACK；
   - 空内容变体：桩始终返回 200 但 `choices` 为空（或无 text 字段）→ 7 行全部 status=0 且 `prompt_content=''`。
6. **验证无唯一键（R1 根因）**：`SHOW INDEX FROM tb_media_prompt;` 确认仅 `PRIMARY`/`idx_task_id`/`idx_task_scene`；人工 `INSERT` 两条相同 `(task_id, scene_index, storyboard_index, prompt_type)` 记录确认可重复插入。
7. **验证 prefetch/背压**：配置 `max_tasks: 1`，一次性投递 3 条长任务（桩 LLM 延迟 10s），观察 RabbitMQ 管理界面 Unacked 数不超过 prefetch=10、同时处理任务数为 1、其余在队列等待。
8. **验证 F6/F7/重连不确定窗口**：在任务处理期间 `docker restart media-prompt-rabbitmq`，待消费者重连稳定后检查该批 task_id：MySQL 行数为 12（未重投或重投后不再写入）或 24（消息被重投并再次处理），`media_task_out` 为 1-2 条；用多个不同 task_id 重复试验，以「至少一轮出现 24 行」证明重投+重复路径存在，并记录出现 12 行的轮次（对应 Broker 已在断连前处理确认、未重投）。不要断言单次重启必然翻倍。
