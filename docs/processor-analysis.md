# `TaskProcessor` 全链路分析

> 本文以 [`backend/src/task/processor.rs`](../backend/src/task/processor.rs) 为入口，沿真实调用链还原一条消息从投递到七类提示词持久化、下游发布与 ACK/NACK 的完整路径。所有结论均引用实际文件路径与符号名称，不引入代码中不存在的接口或行为。README/设计文档中的描述不作为代码事实使用。

---

## 1. 组件与依赖图

```mermaid
graph TD
    subgraph Broker["RabbitMQ Broker"]
        CQ["consume_queue (durable)"]
        PQ["publish_queue (downstream, durable)"]
    end

    subgraph Process["单进程 (main.rs)"]
        C["MqConsumer.run / consume_loop\nmq/consumer.rs"]
        TS["task_semaphore\nSemaphore(max_tasks)"]
        JS["tokio::task::JoinSet\n每消息一个 spawn 任务"]
        P["TaskProcessor.process\ntask/processor.rs"]
        SC["scene::process_scene\ntask/scene.rs"]
        SB["storyboard::process_storyboard\ntask/storyboard.rs"]
        LC["LlmClient.generate\nllm/client.rs"]
        LS["llm_semaphore\nSemaphore(max_llm_requests)"]
        MG["MongoRepo.find_script_by_task_id\ndb/mongo.rs"]
        MS["MySqlRepo.batch_insert_prompts\ndb/mysql.rs"]
        PR["MqProducer.publish_completion\nmq/producer.rs"]
    end

    CQ -->|basic_consume, no_ack=false| C
    C -->|acquire_owned permit| TS
    C -->|spawn move| JS
    JS --> P
    P -->|Step1| MG
    P -->|Step2 顺序遍历| SC
    SC --> SB
    SC -->|scene 级 2 类| LC
    SB -->|storyboard 级 5 类| LC
    LC -->|acquire permit| LS
    LC -->|HTTP POST| EXT["LLM base_url"]
    P -->|Step3 单事务批量| MS
    P -->|Step4| PR
    PR --> PQ
    JS -->|Ok=>basic_ack / Err=>basic_nack requeue=false| CQ
```

依赖装配见 [`main.rs`](../backend/src/task/../../src/main.rs#L50-L74)：`mongo` / `mysql` / `producer` 在启动时各建一次连接，`task_semaphore` 与 `llm_semaphore` 分别由 `config.concurrency.max_tasks`、`config.concurrency.max_llm_requests` 构造（[main.rs:56-57](../backend/src/main.rs#L56-L57)）。`MqProducer` 复用同一个 `channel`（[producer.rs:14-42](../backend/src/mq/producer.rs#L14-L42)），并被 `TaskProcessor` 通过 `Clone` 共享（[main.rs:69-74](../backend/src/main.rs#L69-L74)）。

---

## 2. 消息投递到 ACK/NACK 的完整时序

```mermaid
sequenceDiagram
    participant B as Broker(consume_queue)
    participant L as consume_loop
    participant Sem as task_semaphore
    participant T as spawned task
    participant P as TaskProcessor.process
    participant Mo as MongoRepo
    participant Sc as scene/storyboard + LlmClient
    participant My as MySqlRepo
    participant Pr as MqProducer
    participant D as Broker(publish_queue)

    B->>L: delivery (data, delivery_tag)
    L->>L: serde_json::from_slice::<TaskMessage>
    alt 反序列化失败
        L->>B: basic_nack(tag, requeue=false)
        Note over L: continue，消息被丢弃/进 DLX
    else 成功
        L->>Sem: acquire_owned().await (背压点1)
        Sem-->>L: permit
        L->>T: join_set.spawn(move {permit, tag, ch})
        T->>P: processor.process(msg)
        P->>Mo: find_script_by_task_id (Step1)
        Mo-->>P: ScriptDocument 或 Err
        loop 每个 scene (顺序)
            P->>Sc: process_scene (video_prompt→multi_view→storyboards)
            Sc-->>P: SceneResult 或 Err(场级失败)
        end
        P->>My: batch_insert_prompts(all_prompts) (Step3, 单事务)
        My-->>P: Ok 或 Err
        P->>Pr: publish_completion(task_id) (Step4)
        Note over Pr: channel 未启用 confirm_select，mandatory=false
        Pr->>D: basic_publish (fire-and-forget)
        Note over Pr,D: 两层 .await 仅代表“本地已把帧交给 channel”，非 Broker 确认
        D--xPr: 无路由/无 confirm 时不回错误 (静默丢弃)
        Pr-->>P: Ok(仅本地发送成功) 或 Err(仅本地 channel/连接错误)
        alt process 返回 Ok
            T->>B: basic_ack(tag)
        else process 返回 Err
            T->>B: basic_nack(tag, requeue=false)
        end
    end
```

关键事实：
- `no_ack=false`（[consumer.rs:116-120](../backend/src/mq/consumer.rs#L116-L120)），消费者手动确认。
- ACK/NACK 在 spawn 出的任务内、`process` 返回之后才发生（[consumer.rs:210-231](../backend/src/mq/consumer.rs#L210-L231)）。
- 失败一律 `requeue: false`（[consumer.rs:224-226](../backend/src/mq/consumer.rs#L224-L226)），即**业务失败不会由 Broker 自动重投**；只有“未 ACK”的消息（进程崩溃/通道断开）才会被 Broker 重新投递。
- Step2 的 scene 遍历是**顺序 `for` 循环**（[processor.rs:64-69](../backend/src/task/processor.rs#L64-L69)），`process_scene` 中的 storyboard 也是顺序循环（[scene.rs:105-129](../backend/src/task/scene.rs#L105-L129)）。同一 task 内部没有并行。
- **Step4 的发布是无确认的“尽力投递”**：channel 从未调用 `confirm_select`（全代码库无此调用，`lapin = "2"`），且 `basic_publish` 用 `BasicPublishOptions::default()`（[producer.rs:50-56](../backend/src/mq/producer.rs#L50-L56)）意味着 `mandatory=false`。因此：
  - `basic_publish(...).await?.await?` 的**第二层 `.await` 不是 Broker 的发布确认**。在未启用 confirm 模式时它对应的 `PublisherConfirm` 会立即以“未请求确认”状态返回，只反映“帧是否成功交给本地 channel”，**不代表 Broker 已收下、更不代表消息已入队或被路由**。
  - 因 `mandatory=false`，若 `publish_queue` 不存在或无法路由，Broker**静默丢弃**该消息，**不会**回传 `basic.return`，发布调用照样返回 `Ok`。
  - 故 `publish_completion` 返回 `Ok` **不能推断下游一定收到**；它只排除了“本地 channel/连接层直接报错”这一种情况。

---

## 3. 七类提示词的依赖顺序与跳过规则

提示词枚举定义于 [`model/prompt.rs`](../backend/src/model/prompt.rs#L7-L15)，storyboard 级顺序由 [`PromptType::storyboard_sequence`](../backend/src/model/prompt.rs#L31-L39) 固定。

| 顺序 | 类型 | 层级 | 依赖来源（代码） | 失败后果 |
|---|---|---|---|---|
| 1 | `video_prompt` | 场级 | 仅 `scene_description`（[scene.rs:37-54](../backend/src/task/scene.rs#L37-L54)） | **整任务 Err**（`?` 传播，[scene.rs:48](../backend/src/task/scene.rs#L48)） |
| 2 | `multi_view_prompt` | 场级 | `video_prompt` 内容（[scene.rs:71-88](../backend/src/task/scene.rs#L71-L88)） | **整任务 Err**（`?` 传播，[scene.rs:82](../backend/src/task/scene.rs#L82)） |
| 3 | `text_to_image` | 分镜级 | `video_prompt`+`multi_view_prompt`+分镜内容（[types.rs:277-289](../backend/src/llm/types.rs#L277-L289)） | 记录 failed，短路后续（[storyboard.rs:75-112](../backend/src/task/storyboard.rs#L75-L112)） |
| 4 | `spatial_composition_drawing` | 分镜级 | 依赖 `text_to_image`（`get_previous`，[types.rs:290-305](../backend/src/llm/types.rs#L290-L305)） | 记录 failed，短路后续 |
| 5 | `fusion_image` | 分镜级 | 依赖 `text_to_image`+`spatial_composition_drawing`（[types.rs:306-324](../backend/src/llm/types.rs#L306-L324)） | 记录 failed，短路后续 |
| 6 | `sound_effect` | 分镜级 | `video_prompt`+分镜内容（[types.rs:325-335](../backend/src/llm/types.rs#L325-L335)） | 记录 failed，短路后续 |
| 7 | `special_effect` | 分镜级 | `video_prompt`+分镜内容（[types.rs:336-346](../backend/src/llm/types.rs#L336-L346)） | 记录 failed，短路后续 |

**依赖上下文的真实传递机制**：storyboard 循环用 `previous_prompts: Vec<(PromptType, String)>` 累积已成功的分镜级结果（[storyboard.rs:35,73](../backend/src/task/storyboard.rs#L35-L73)），`PromptContext::get_previous` 按类型查找（[types.rs:350-356](../backend/src/llm/types.rs#L350-L356)）。因此 `spatial_composition_drawing`/`fusion_image` 引用的“前序内容”**依赖它们的成功前序**存在于 `previous_prompts`；若 `text_to_image` 失败则整个分镜序列在该点 `break`（[storyboard.rs:112](../backend/src/task/storyboard.rs#L112)），后续 4 类**根本不发起 LLM 调用**，只打印 `warn!`“Skipped”日志（[storyboard.rs:100-110](../backend/src/task/storyboard.rs#L100-L110)），**不写入任何 skipped 行**。

**跳过规则要点**：短路只在**同一分镜内**生效。某分镜失败不会影响同场其他分镜（外层 `for sb` 继续，[scene.rs:105-129](../backend/src/task/scene.rs#L105-L129)），也不影响后续 scene——除非失败的是场级 video/multi_view（Stage1/2）。

---

## 4. 两级并发限制如何形成背压

- **任务级信号量** `task_semaphore`（大小 `max_tasks`）：消费循环在读取到一条消息后、spawn 之前 `acquire_owned().await`（[consumer.rs:193](../backend/src/mq/consumer.rs#L193)）。permit 被 move 进 spawn 的任务并在任务结束时释放（[consumer.rs:210-211](../backend/src/mq/consumer.rs#L210-L211)）。当 `max_tasks` 个任务在飞行中时，`consume_loop` **阻塞在 `acquire_owned().await`**，不再从 `consumer.next()` 取新消息 → 未取走的消息受 `prefetch_count` 限制留在 Broker，形成对上游的背压。
- **LLM 级信号量** `llm_semaphore`（大小 `max_llm_requests`）：`LlmClient.generate` 在每次调用开始 `acquire().await`（[client.rs:52-56](../backend/src/llm/client.rs#L52-L56)），permit 在函数返回时释放。它被所有并发 task 共享（`LlmClient` 派生 `Clone`，[client.rs:18-24](../backend/src/llm/client.rs#L18-L24)，单实例注入 processor）。

**叠加效应**：由于同一 task 内 scene→storyboard→prompt 全是顺序 `await`，单 task 同一时刻只占用 1 个 LLM permit。全局并发 LLM 调用数 = min(在飞行 task 数, `max_llm_requests`)，上界又被 `max_tasks` 约束。当 `max_llm_requests < max_tasks` 时，LLM 信号量成为瓶颈：部分 task 会卡在 `generate` 的 `acquire()`，其持有的 task permit 不释放，进而回压 `consume_loop`，最终回压到 Broker 的未投递消息。**重试等待也占用 permit**：`generate` 的退避 `sleep`（[client.rs:64-75](../backend/src/llm/client.rs#L64-L75)）发生在持有 LLM permit 期间，故大量 5xx 重试会显著降低有效 LLM 并发，加剧背压。

---

## 5. 失败点逐项分析

以下每个失败点均给出：**当时已生成/已写入数据**、**是否产生下游消息**、**Broker 最终处置**、**再次投递后的结果**、**现有幂等保障**。

> 前置事实：整个 `process` 对**已生成的内存态 prompt** 的持久化只发生在 **Step3 单事务** [batch_insert_prompts](../backend/src/db/mysql.rs#L31-L92)；下游消息只在 **Step4** [publish_completion](../backend/src/mq/producer.rs#L45-L65) 产生；ACK/NACK 只在 spawn 任务尾部产生。

### 5.1 场级失败（video_prompt / multi_view_prompt 失败）
- 触发：`process_scene` 中 Stage1/2 的 `generate` 返回 `Err`，经 `?` 传播（[scene.rs:48-54](../backend/src/task/scene.rs#L48-L54) / [scene.rs:82-88](../backend/src/task/scene.rs#L82-L88)），`process` 在 Step2 循环内直接 `?` 返回 `Err`（[processor.rs:65](../backend/src/task/processor.rs#L65)）。
- 已生成数据：仅停留在**内存 `all_prompts`**（当前 scene 之前的成功结果 + 本 scene 已成功的部分）。**从未到达 Step3**。
- 是否写库：**否**（Step3 未执行）。
- 是否产生下游消息：**否**（Step4 未执行）。
- Broker 处置：`process` 返回 `Err` → spawn 任务执行 `basic_nack(requeue=false)`（[consumer.rs:221-228](../backend/src/mq/consumer.rs#L221-L228)）→ 消息被丢弃（或路由到 DLX，如队列配置了 DLX，代码未声明 DLX）。
- 再次投递结果：因 `requeue=false`，**不会自动重投**；若人工/DLX 重投，则整条链从 Mongo 重新拉取重跑，无去重。
- 幂等保障：**无**。此路径本身不写库，暂无重复风险；但注意 MySQL 表无唯一键（见 5.7）。

### 5.2 分镜中途失败（storyboard 内某 prompt 失败）
- 触发：`process_storyboard` 内 `generate` 返回 `Err`（[storyboard.rs:75-114](../backend/src/task/storyboard.rs#L75-L114)）。
- 已生成数据：该分镜**已成功的 prompt 以 success 行保留**，失败的那一类写入 **1 条 failed 行**（[storyboard.rs:86-96](../backend/src/task/storyboard.rs#L86-L96)），失败点之后的类型**不生成、不写行**（仅 warn 日志）。`has_error=true` 使 `failed_storyboards` 计数 +1（[scene.rs:124-126](../backend/src/task/scene.rs#L124-L126)）。
- 是否写库：**是**——但只有当整任务后续不发生场级失败、顺利走到 Step3 时才落库。分镜级失败**不**使 `process` 返回 `Err`（`process_storyboard` 返回值不是 `Result`）。
- 是否产生下游消息：**是**（若 Step3/Step4 成功）。
- Broker 处置：任务整体 `Ok` → `basic_ack`（[consumer.rs:215-219](../backend/src/mq/consumer.rs#L215-L219)）。
- 再次投递结果：正常路径下不重投。
- 幂等保障：**无**；且**这是“部分结果被误判成功”的核心来源**——下游收到的完成消息不携带任何失败信息（`TaskMessage` 只有 `task_id`，[script.rs:32-35](../backend/src/model/script.rs#L32-L35)），下游无法从消息本身得知有分镜缺类。

### 5.3 批量写入失败（Step3 MySQL 失败）
- 触发：`batch_insert_prompts` 中 `begin` / `execute` / `commit` 任一 `Err`（[mysql.rs:36-76](../backend/src/db/mysql.rs#L36-L76)），经 `map_err` 记录后 `?` 传播（[processor.rs:79-85](../backend/src/task/processor.rs#L79-L85)）。
- 已生成数据：全部 prompt 都在内存 `all_prompts`。事务语义：`tx` 在 `Err` 时 drop 即回滚，故**要么全部提交、要么全部不提交**（单事务，[mysql.rs:36,73,76](../backend/src/db/mysql.rs#L36-L76)）。若失败发生在 `commit` 之后的网络确认层，行可能已落库但仍返回 `Err`（sqlx 的 commit 语义，代码无法区分——见第 7 节）。
- 是否产生下游消息：**否**（Step4 在 Step3 之后，[processor.rs:87-94](../backend/src/task/processor.rs#L87-L94)）。
- Broker 处置：`process` 返回 `Err` → `basic_nack(requeue=false)`。
- 再次投递结果：若人工/DLX 重投，重新跑全链并**再次 `batch_insert`**；由于表无唯一键，**会产生重复行**（见 5.7）。
- 幂等保障：**无**去重；事务保证的是本次调用的原子性，不保证跨投递幂等。

### 5.4 下游发布失败（Step4 publish 失败）
- 触发：`publish_completion` 的 `basic_publish(...).await?.await?` 任一层返回 `Err`（[producer.rs:50-61](../backend/src/mq/producer.rs#L50-L61)），经 `map_err` 后 `?` 传播（[processor.rs:88-94](../backend/src/task/processor.rs#L88-L94)）。由于 channel 未启用 confirm 且 `mandatory=false`（见第 2 节关键事实），**这里的 `Err` 只会在本地 channel/连接层出错时产生**（如连接已断、channel 已关闭）；它**不覆盖**“Broker 未入队 / 无法路由 / 消息在 Broker 侧丢失”这些情况——那些情况下发布**仍返回 `Ok`**。
- 已生成数据：**Step3 已成功提交**——七类提示词（含 failed 行）**已持久化到 MySQL**。
- 是否产生下游消息：
  - **返回 `Err`（本地发送失败）**：帧未成功交给 channel，下游**几乎可以确定未收到**。
  - **返回 `Ok`**：仅代表帧已交给本地 channel，**无法据此断定下游已收到**；若队列缺失/路由失败，消息被 Broker 静默丢弃，下游**收不到**却不报错。即“发布成功”与“下游收到”之间没有代码层面的保证。
- Broker 处置：仅当返回 `Err` 时 `process` 才返回 `Err` → `basic_nack(requeue=false)`，**尽管数据已写库**。返回 `Ok`（即便下游实际没收到）则走 ACK 分支，消息被正常确认。
- 再次投递结果：只有 `Err` 分支才可能被人工/DLX 重投，重投则链条重跑 → **MySQL 再写一份重复行**（5.7）。`Ok`-但-下游未收到的情形**不会重投**，表现为“已写库、已 ACK，但下游永远收不到通知”的静默丢失。
- 幂等保障：**无**。既存在“已写库却因本地发送失败被 NACK”的矛盾（重复写入来源），也存在“发布返回 Ok 但下游漏收且不重投”的静默丢失来源。

### 5.5 ACK 失败
- 触发：`process` 返回 `Ok`，但 `basic_ack(tag)` 返回 `Err`（[consumer.rs:217-219](../backend/src/mq/consumer.rs#L217-L219)）。代码仅 `error!` 记录，**不重试、不改变流程**。
- 已生成数据：Step3 已提交、Step4 发布调用已返回 `Ok`（本次 `process` 为 `Ok` 意味着发布未在本地报错，但**不保证下游已收到**，见 5.4）。
- 是否产生下游消息：**发布帧已交给本地 channel**；下游是否真正收到取决于 Broker 是否入队/路由成功，代码无从确认。
- Broker 处置：ACK 未被 Broker 接受（通常因通道/连接已断）→ 该消息在 Broker 看来**仍未确认**，连接断开后会被**重新投递**。
- 再次投递结果：重投后整链重跑 → **MySQL 重复写入**（5.7）+ **再次执行一次 Step4 发布**（若首次确实已送达，则下游可能收到重复消息；若首次被静默丢弃，则这次可能是首次送达）。即便首次业务其实已完成，也无法避免重复副作用。
- 幂等保障：**无**。这是“正常完成也可能重复”的路径。

### 5.6 进程在关键步骤之间崩溃
未 ACK 的消息在连接断开后由 Broker 重投（`no_ack=false`）。按崩溃位置：

| 崩溃点 | 已写 MySQL？ | 已发下游？ | 重投后行为 |
|---|---|---|---|
| Step1/Step2 期间（Mongo/LLM 中） | 否 | 否 | 全链重跑，无副作用残留 |
| Step3 提交后、Step4 之前 | **是** | 否 | 重投重跑 → **MySQL 重复行**；下游首次收到消息（若这次发布真被 Broker 入队） |
| Step4 `basic_publish` 返回 Ok 后、`basic_ack` 之前 | 是 | **本地已发帧，下游是否收到不确定** | 重投重跑 → **MySQL 重复行**；若首次发布已被 Broker 入队则**下游重复**，若被静默丢弃则这次才首次送达 |
| `basic_ack` 已发出但 Broker 未处理即崩溃 | 是 | 本地已发帧（同上） | 同上，是否重投取决于 Broker 是否已登记 ACK |

- 幂等保障：**无**。崩溃窗口（Step3 之后 ~ ACK 之前）是重复写入与下游重复/漏收的必然来源，因为**写库/发布/ACK 三者非原子**，且发布本身无 Broker 确认，无法在崩溃后判定下游是否已收到。

### 5.7 MySQL 表缺唯一约束（贯穿性事实）
[schema.sql:9-27](../backend/sql/schema.sql#L9-L27) 中 `tb_media_prompt` 仅有自增主键 `id` 与**非唯一**索引 `idx_task_id`、`idx_task_scene`。**没有** `(task_id, scene_index, storyboard_index, prompt_type)` 唯一键，`batch_insert_prompts` 用的是普通 `INSERT`（[mysql.rs:40-73](../backend/src/db/mysql.rs#L40-L73)），非 `INSERT ... ON DUPLICATE KEY` / `REPLACE`。因此**任何重投都会整份追加重复行**，无法在数据库层去重。

---

## 6. 三个最可能的风险与可复验时间线

### 风险 A：重复写入（MySQL 重复行）
- 根因：写库/发布/ACK 非原子 + 表无唯一键（[mysql.rs:40-76](../backend/src/db/mysql.rs#L40-L76) 与 [schema.sql:24-26](../backend/sql/schema.sql#L24-L26)）+ 失败路径虽 `requeue=false` 但 crash/ACK 失败会触发 Broker 重投。
- 复验时间线：
  1. 投递 task_id=T，脚本含 1 场 1 分镜。
  2. `process` 走完 Step3（提交成功）与 Step4（`basic_publish` 本地返回 `Ok`，注意这不代表 Broker 已确认）。
  3. 在 `basic_ack` 执行前 `kill -9` 进程（或令 ACK 因连接断开失败，见 5.5）。
  4. 重启进程 → Broker 重投 T → 再次 Step3 → 查询 `SELECT count(*) FROM tb_media_prompt WHERE task_id=T AND prompt_type='video_prompt'` 返回 **2**。

### 风险 B：任务丢失（业务失败被永久丢弃 / 已写库却判失败）
- 根因：所有 `Err` 一律 `basic_nack(requeue=false)`（[consumer.rs:224-226](../backend/src/mq/consumer.rs#L224-L226)），代码未声明 DLX/重试队列（[consumer.rs:101-110](../backend/src/mq/consumer.rs#L101-L110) 仅声明 durable 主队列）。此外由于发布无 confirm、`mandatory=false`，还存在**第二种丢失形态**：发布返回 `Ok` 但消息被 Broker 静默丢弃（见 5.4），此时任务被 ACK 却无人收到通知。
- 复验时间线（形态一：本地发送失败 → NACK 丢弃）：
  1. 投递 task_id=T。
  2. 令 Step4 的 `basic_publish` 在**本地 channel/连接层**失败——真实注入方式：任务处理到 Step3 之后、Step4 之前，从 Broker 侧强制关闭该生产者连接/通道（`rabbitmqctl close_connection "<producer 连接>" "test"`，或用 management HTTP API `DELETE /api/connections/{name}`）。`MqProducer` 持有的是启动时建立的长连接（[producer.rs:21-42](../backend/src/mq/producer.rs#L21-L42)），连接被关闭后 `basic_publish(...).await?` 会返回 `Err`。
  3. `process` 返回 `Err` → `basic_nack(requeue=false)`。
  4. 观察：MySQL **已存在** T 的七类结果（Step3 已提交），但 consume_queue 中消息被丢弃、下游**从未收到**完成通知 → 任务在系统视角“丢失/悬挂”，且无 DLX 兜底。
- 复验时间线（形态二：发布 Ok 但静默丢弃 → 误 ACK）：
  1. 进程正常启动（`MqProducer::connect` 会 `queue_declare` 目标队列，[producer.rs:25-34](../backend/src/mq/producer.rs#L25-L34)，故队列此刻存在）。
  2. 在投递 T **之前**，从外部删除该队列：`rabbitmqctl delete_queue <publish_queue>`（或 management API `DELETE /api/queues/{vhost}/{name}`）。生产者不会重新声明它。
  3. 投递 T，走完 Step3、Step4。因 default exchange + `mandatory=false`，路由到不存在队列的消息被 Broker **静默丢弃**，`basic_publish` 仍返回 `Ok` → `process` 返回 `Ok` → `basic_ack`。
  4. 观察：MySQL 有完整结果、consume_queue 已确认，但 `rabbitmqctl list_queues name messages` 中该队列不存在/无消息，下游永不收到，且不会重投。

### 风险 C：部分结果被误判成功（下游以为整任务完整）
- 根因：分镜级失败不使 `process` 返回 `Err`（[storyboard.rs:117-121](../backend/src/task/storyboard.rs#L117-L121) 返回非 `Result`；[processor.rs:64-69](../backend/src/task/processor.rs#L64-L69) 只累加计数），Step4 的 `TaskMessage` 仅含 `task_id`（[producer.rs:45-46](../backend/src/mq/producer.rs#L45-L46)，[script.rs:32-35](../backend/src/model/script.rs#L32-L35)），不含 `failed_storyboards`。
- 复验时间线：
  1. 投递含 1 场 2 分镜的 task_id=T；令第 1 个分镜的 `text_to_image` 失败（如 LLM 返回 4xx，[client.rs:203-210](../backend/src/llm/client.rs#L203-L210)）。
  2. 该分镜只落 `text_to_image` 一条 **failed 行**，其余 4 类**无行**；第 2 个分镜正常 5 类成功。
  3. `process` 仍返回 `Ok` → `basic_ack` + 下游收到 `{task_id:T}`。
  4. 下游按“收到完成消息=任务完整”处理，但 `SELECT * FROM tb_media_prompt WHERE task_id=T` 显示第 1 分镜缺 4 类且有 failed 行 → 部分结果被当成成功。

---

## 7. 实际查看的文件清单

- [backend/src/task/processor.rs](../backend/src/task/processor.rs)
- [backend/src/task/scene.rs](../backend/src/task/scene.rs)
- [backend/src/task/storyboard.rs](../backend/src/task/storyboard.rs)
- [backend/src/task/mod.rs](../backend/src/task/mod.rs)
- [backend/src/mq/consumer.rs](../backend/src/mq/consumer.rs)
- [backend/src/mq/producer.rs](../backend/src/mq/producer.rs)
- [backend/src/mq/mod.rs](../backend/src/mq/mod.rs)
- [backend/src/db/mongo.rs](../backend/src/db/mongo.rs)
- [backend/src/db/mysql.rs](../backend/src/db/mysql.rs)
- [backend/src/llm/client.rs](../backend/src/llm/client.rs)
- [backend/src/llm/types.rs](../backend/src/llm/types.rs)
- [backend/src/model/prompt.rs](../backend/src/model/prompt.rs)
- [backend/src/model/script.rs](../backend/src/model/script.rs)
- [backend/src/config.rs](../backend/src/config.rs)
- [backend/src/error.rs](../backend/src/error.rs)
- [backend/src/main.rs](../backend/src/main.rs)
- [backend/src/server/state.rs](../backend/src/server/state.rs)
- [backend/sql/schema.sql](../backend/sql/schema.sql)

---

## 8. 无法仅从代码确认的事项

1. **Broker 侧队列参数**：代码只 `queue_declare(durable=true)`（[consumer.rs:101-110](../backend/src/mq/consumer.rs#L101-L110)、[producer.rs:25-34](../backend/src/mq/producer.rs#L25-L34)），是否配置了 DLX、TTL、`x-dead-letter-exchange`、镜像/quorum 等无法从代码判定；`basic_nack(requeue=false)` 后消息的去向（直接丢弃 vs 进 DLX）取决于 Broker 端队列声明。
2. **`publish_completion` 返回 `Ok` 后消息在 Broker 侧的真实命运**：代码**未**调用 `confirm_select`、`basic_publish` 用 `mandatory=false`（[producer.rs:50-56](../backend/src/mq/producer.rs#L50-L56)），因此 `basic_publish(...).await?.await?` 的第二层 `.await` **不是** publisher confirm，返回 `Ok` 只表示帧交给了本地 channel。消息是否被 Broker 真正接收、入队、持久化到磁盘，代码层面**无法确认**——需靠 Broker 端 confirm 模式或队列观测才能判定，而当前代码两者都没有。
3. **MySQL `commit` 失败后的真实落库状态**：sqlx `tx.commit().await` 返回 `Err` 时行是否已持久化（提交在服务端成功但响应丢失）无法从代码区分（[mysql.rs:76](../backend/src/db/mysql.rs#L76)）。
4. **信号量实际大小**：`max_tasks` / `max_llm_requests` 的具体取值来自运行时 `config.yaml`（[config.rs:54-58](../backend/src/config.rs#L54-L58)），代码只约束 `>0`，无法从源码得知生产取值，因此背压强弱是配置相关。
5. **同一 task_id 是否会被重复投递到 consume_queue**：上游生产者是否去重、是否会重复投递同一 task_id 属于系统外部行为，代码不做任何 task_id 级去重。
6. **进程崩溃后未 ACK 消息的重投时机**：依赖 Broker 检测连接断开并重投，具体延迟/是否重投由 Broker 与网络决定，非本代码控制。

---

## 9. 最小验证方案

> 目标：以最小改动、不修改业务代码，复验第 6 节三类风险。均可借助 [main.rs:60-65](../backend/src/main.rs#L60-L65) 暴露的 `simple_text_json + /mock-llm` 机制与本地 Broker/DB 完成。

1. **环境**：本地启动 RabbitMQ、MongoDB、MySQL（按 [schema.sql](../backend/sql/schema.sql) 建表），`config.yaml` 设 `concurrency.max_tasks=1`、`max_llm_requests=1` 便于串行观察；`llm.provider=simple_text_json`、`base_url=.../mock-llm`。
2. **准备数据**：向 Mongo 写入 task_id=T 的 `ScriptDocument`（1 场 2 分镜），字段对齐 [script.rs:5-29](../backend/src/model/script.rs#L5-L29)。
3. **验风险 C（误判成功）**：让 mock-llm 对 `text_to_image` 返回 4xx（触发 [client.rs:203-210](../backend/src/llm/client.rs#L203-L210) 非重试失败）。投递 `{task_id:T}` 到 consume_queue。预期：进程 ACK、publish_queue 收到 `{task_id:T}`，MySQL 中 T 的第 1 分镜缺 4 类且有 1 条 `status=1`。
4. **验风险 A（重复写入）**：mock-llm 全部返回 200。投递 T，用日志确认走到 “Published completion message”（[producer.rs:63](../backend/src/mq/producer.rs#L63)）后、“ACKing” 之前对进程 `kill -9`。重启后观察 `SELECT count(*) ... WHERE task_id=T` 翻倍。
5. **验风险 B（两种丢失形态）**：mock-llm 全 200。
   - 形态一（本地发送失败 → NACK）：任务运行至 Step3 之后、Step4 之前，从 Broker 侧强制关闭生产者连接（`rabbitmqctl close_connection "<producer 连接名>" "fault-injection"`，连接名用 `rabbitmqctl list_connections` 查）。预期：`basic_publish` 报 `Err` → `process` 返回 `Err` → `basic_nack(requeue=false)`，MySQL 已有完整结果、consume_queue 无重投、下游无消息。
   - 形态二（发布 Ok 但静默丢弃 → 误 ACK）：进程启动后、投递 T 前用 `rabbitmqctl delete_queue <publish_queue>` 删除下游队列（`mandatory=false` 使路由失败被静默丢弃）。预期：`basic_publish` 仍返回 `Ok` → 进程 `basic_ack`，MySQL 有完整结果但下游从未收到、且不重投。
   - 两种形态均用 `rabbitmqctl list_queues name messages` 确认下游无消息，并据此确认无 DLX 兜底。
6. **观测点**：全程用结构化日志的 `task_id`、“Batch inserted prompt results”（[mysql.rs:78-89](../backend/src/db/mysql.rs#L78-L89)）、“Published completion message”、“ACKing / NACKing”（[consumer.rs:216-227](../backend/src/mq/consumer.rs#L216-L227)）交叉核对每一步的实际发生顺序。

> 注：以上验证仅涉及配置、mock 数据与进程信号，不改动任何业务代码。
