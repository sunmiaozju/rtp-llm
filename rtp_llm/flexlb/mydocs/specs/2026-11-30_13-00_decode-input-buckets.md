# FlexLB：按输入长度隔离 Decode 队列与选路

基线 `1031a1181b` · 实现分支 `feat/decode-input-buckets` · 适用范围：单流量 group、`QUEUE + NON_BATCH_V2`。下文保留已确认的目标，文末记录实现验证与两项基线偏差。

## 目标与完成条件

Prefill（P）仍从全部合法候选中选择。需要独立 Decode（D）时，P 成功出队后，用 Schedule 请求的 `seq_len` 选定唯一的 D VipServer，将请求送入该池专属的队列。每个队列有专属 consumer；等待、重试、容量判断和 AutoTPM 的 D 抢占都在本池内完成。

完成的证据：长桶满载且短桶空闲时，已取得 P 名额的短请求先完成，长请求不串桶；桶内有可用容量时不抢占，确需抢占时仅返回所选桶内、所选 D 上符合原规则的请求 ID。旧单 D 配置继续通过现有调度回归。只改 FlexLB，不修改 master-client、客户端降级或引擎协议。

## 配置：一个桶对应一个服务发现地址

在 `MODEL_SERVICE_CONFIG.role_endpoints[]` 的同一个 group 内，旧的 `decode_endpoint` 和新的 `decode_buckets` 二选一。没有独立 D 的部署仍可两者都不填。以下阈值和地址仅作示例：

```json
{
  "role_endpoints": [{
    "group": "inference",
    "prefill_endpoint": {"address": "p", "discovery": {"type": "vipserver"}},
    "decode_buckets": [
      {"name": "short", "constraints": [{"type": "INPUT_TOKENS", "max": 8191}], "endpoint": {"address": "d-short", "discovery": {"type": "vipserver"}}},
      {"name": "long", "endpoint": {"address": "d-long", "discovery": {"type": "vipserver"}}}
    ]
  }]
}
```

- `EndpointBucket` 包含 `name`、`constraints` 列表和 `endpoint`。每个显式桶都必须有非空白名称，且在同一 group 内唯一。旧的 `decode_endpoint` 配置不需要名称。
- 桶内所有条件须同时满足；桶之间按配置顺序取第一个命中项。条件的 `type` 决定实现，目前 `INPUT_TOKENS` 匹配请求的 `seq_len`，不按缓存命中量或 `max_new_tokens` 分类。上例中 `8191` 走 `d-short`，`8192` 走 `d-long`。实际容量检查仍用未取整的原始需求。
- 在启动配置边界校验：两种 D 写法不能并存；显式桶列表非空，每项均有有效 endpoint。除最后一桶外必须提供至少一个条件，最后一桶省略条件列表或使用空列表。`INPUT_TOKENS` 的 `min/max` 是非负闭区间，至少设置一端。范围重叠时首个匹配优先，无须按数值排序。单 D 等价于一个无条件桶。服务角色仍只有一个 `DECODE`。
- 阈值、endpoint 和 consumer 分配是启动拓扑；服务发现成员仍动态刷新。一个物理 worker 只挂在一个 D VipServer 下是部署契约，不增加跨池去重、冲突检测或迁移协调。
- SDK 侧口径已核对：`working-projects/master-client/rust-sdk/src/hashing.rs` 对组装后的 token IDs 取长度，`src/client.rs` 将该值填入 Generation 请求；Qwen 图像及视频展开后的 pad tokens 都已计入。FlexLB 只消费 wire 字段，不重算多模态长度。

## 从服务发现到桶内选路

包边界：`org.flexlb.dao.constraint` 放请求匹配接口 `BucketConstraint`、具体条件和可复用的 `InputTokenRange`，不引用 endpoint 或队列。Jackson 按每项的 `type` 反序列化；`EndpointBucket` 组合条件列表与发现地址。`DecodeQueueBucket` 将条件列表绑定到队列，匹配时调用接口，不区分具体类型。

| 位置（相对 FlexLB 根目录，列类名） | 设计 |
|---|---|
| `GroupRoleEndpoint`、`ServiceRoute`、`ModelMetaConfig`、`ModelServiceConfiguration` | 区分“group 是否部署了 D”和“该角色有几个发现地址”。角色枚举只出现一次，启动校验和发现轮询则必须枚举全部桶的 endpoint，并沿用父 group。 |
| `RoutingServiceDiscovery`、`WorkerAddressService`、`EngineSyncRunner`、`WorkerStatus` | 在知道来源 endpoint 的地方保留 D 的池标识（配置的服务地址），让每个展开后的逻辑 engine 都可被选路识别。不同池的 worker 仍共用现有 role/address 注册表；`engineIndex`、generation、容量账本、`deploymentName` 和 DP group 含义不变。沿用各 endpoint 独立的最近非空发现快照；单次发现为空不等于清空该桶。 |
| `LocalStandbyCacheManager`、`KvcmWorkerMetadataResolver` | 核对并调整现有单 endpoint 假设：多个 D 地址不能让同一 role/group 的 HBM 容量被重复相加，也不能因没有旧 `decode_endpoint` 就跳过已配置的 D 角色。P 的缓存匹配范围不变。 |
| `RequestSchedulerV2.sendToDecodeQueue` | 保留不需要 D 时的直接发布分支；需要 D 时，以 `seq_len` 查到目标队列并入队。长度判断只在一个位置定义，未来换分类条件无需改 `DecodeQueue`、consumer 或评分公式。不引入通用标签解释器。 |
| `DecodeQueue`、`DecodeQueueConsumerPoll`、`DecodeQueueConsumer` | 每桶复用一套现有队列及消费循环。consumer 启动时绑定队列和池标识，取队首后只选本池 D。保留每队现有 FIFO/PRIORITY 排序、重试和截止时间；不同桶之间无优先级排序或线程借用。启动、关闭覆盖全部队列和消费线程。 |
| `DecodeSelector` | 主扫描和 DP 不完整时的二次扫描都使用同一池的候选。先限定流量 group 和池，再统计 DP ranks、收集空机/可容纳/已满节点。不能借用另一个 VipServer 的 rank 拼出完整 DP 组。无合法候选返回等待，不等同于“候选全满”。 |

启动时以 `dispatcher.decodeQueueThreads` 为整实例总数 `T`（未配时为 JVM 可见处理器数）。`B` 个桶各分 `T / B` 的整数部分，按配置顺序前 `T % B` 个桶各多一个。48/2 → 24、24；49/2 → 25、24；单桶使用全部线程。`0 < T < B` 启动报错。无独立 D 的部署不应用分桶除法。`requestPrepareMaxThreads` 不参与计算。

## AutoTPM：只改变 D 候选范围

**判据：将其余桶从部署中拿掉，本桶的队列顺序、D 选择、是否允许抢占、受害者资格和发布/回滚语义，应与同一组 worker 的单队列基线一致。** 等价指规则一致；成本并列时仍沿用现有随机选择。

1. 消费者只看本池。先尝试空 D 的原子空机预留；否则在有容量的节点中按原成本选 D。普通预占竞争失败就按最新状态重选本池，不因单台失败发起抢占。
2. 只有扫描确认**本池全部合格 D 都满**，才从本池满节点选一台。该节点再尝试普通预占；仍失败且原策略允许 RETURN 抢占时，才对**这一个 D**规划 victim。另一桶有空机不阻止合法的桶内抢占；另一桶有低优请求也不会成为替代 victim。
3. 复用 `DecodeQueueConsumer.preempt` 和 `DecodePreemptionCoordinator`。在本基线 V2 的 RETURN 路径，仅可选择原规则允许的、严格低优先级的引擎侧请求。即使配置列有 `DECODE_RESERVED`，也不扩展 V2 的 victim 范围；不把等 D 的请求变成可淘汰对象。若本桶抢占不成，保留原等待行为。
4. 保留预占、permit 和 victim 标记的既有发布事务。只有成功发布才返回 `preempt_request_ids`，由调用方处理；FlexLB 不额外发 Cancel RPC。发布前取消或发布失败则按原逻辑撤销，不遗留 victim 标记或容量占用。

**边界：** 分桶发生在 P 出队之后。此前主队列满时淘汰低优等待项、P 共享名额满时将所选 P 的低优等待项退回主队列，是共享资源上的既有规则，均不新增按未来 D 桶的过滤。“不能跨桶抢占”约束的是 D 阶段；不是把入口或 P 分成两套 AutoTPM。

## 等待、清理和共享 P 的影响

- P 出队后，请求已占 P 在途、共享子队列和全局名额。本桶无 D 时沿用原重试，并保留 P 预占；桶间独立出单的前提是请求已取得 P 名额。若长请求耗尽共享 P 或全局名额，短请求仍可能在进入短 D 队列前等待。
- 对尚未选 P 的请求，缓存亲和比较的是预计 TTFT。高命中 P 若超出最快 P 的 `maxExtraTtftMs` 窗口，不再因这条亲和规则获选；其他更快的 P 可以胜出，但不保证是空 P。已在等 D 的请求不会因出现空 P 自动迁移。
- `RequestCleanup.releaseEnded` 需要定位请求对应的 D 队列，取消、超时只删除该队列中的等待项。可按不变的请求输入和启动拓扑用同一规则定位；不额外维护一个可与队列归属矛盾的可变标签。保留 stage 对入队与取消并发的约束，消费者不得交付已结束请求。
- 已被 consumer 取走的请求仍由原 consumer 归还其未发布的 D 资源；P 失效时先释放旧预占，再退主队列重选，保留原顺序号和绝对截止时间。已发布的资源仍由 worker 上报收回。全局队列计数不按桶复制。
- 错误捕获沿用配置解析、发现调用、消费线程等现有边界。配置错误指出桶序号及字段；不对合法的满载等待、重试或无候选逐次加日志。

## TDD 验收（文档批准后执行）

每次只做一个失败行为用例及对应实现。优先使用已有的配置加载、服务发现、Schedule/取消响应和已有抢占事务用例；不为测试新增生产入口。并发用例通过已知容量、可控发布点和完成信号安排先后，不靠固定 sleep 推测结果。

| 场景 | 可观察结果 |
|---|---|
| 单池配置；新配置边界；配置错误 | 单 D 返回原池地址；8191/8192 分别命中短/长，改变输出预算不换池；互斥写法、无效区间、缺少兜底桶及线程不足在启动时报错。验证均分和余数分配。 |
| 发现两个 D 地址 | 两者的成员都进入调度；分别刷新时保留来源，多个逻辑 engine 不丢身份，不重复统计同一 role/group 容量。 |
| 长桶满、不可抢，短桶空 | 两线程两桶，P 名额充足；长请求先在等 D，随后短请求在释放长 D 前拿到短 D；恢复长 D 后原长请求从长桶交付。 |
| 同桶有可用 D，另一台 D 有低优 victim | 使用同桶可用 D，不带 victim ID。单台预占竞争失败也不直接触发抢占。 |
| 两桶都有低优请求，长桶全满 | 高优长请求仅返回所选长 D 上符合规则的 ID。若仅短桶有可抢 victim，长请求等待；同优请求、仅本地未交付的预占均不因此成为 victim。 |
| DP 回扫、发布前取消 | 本桶最低成本 DP 不完整时只在本桶回扫。已准备 RETURN 抢占但未发布时取消，调用方拿不到 victim ID，原 victim 和容量状态恢复。 |
| 等 D 时取消、超时或 P 失效 | 已结束请求不在恢复容量后交付；后续请求可复用释放的 P 名额。P 失效退主队列的原请求仍按原截止时间和长度选路。 |

验证入口：`ServiceRouteTest`、`ModelServiceConfigurationTest`、`DecodeSelectorTest`、`DecodeQueueConsumerTest`、`RequestSchedulerV2Test` 和现有 Schedule/抢占回归；开发收尾运行 FlexLB 全 reactor `./mvnw spotless:check -Pspotless-check`。落地时同步已有配置参考和 AutoTPM 调度文档，不把未实现的行为提前写成现状。

## 实现验证与审核记录

- 配置、发现来源、按长度入队、池内 DP 扫描和独立消费均已实现。对应公开文档为 `docs/architecture/reference/01-configuration.md`、`docs/architecture/workers/01-discovery-and-registration.md` 和 `docs/design/scheduling/01-autotpm.md`。未加锁，也未改动 D 的容量账本或 RETURN 抢占事务。
- 用一个 FlexLB 实例、一个模拟 P、两个模拟 D，通过 `static-env` 服务发现和真实 gRPC Schedule 验证：8191、8192 各两次，分别搭配 64、2048 的 `max_new_tokens`，四个响应均命中预期 D。未连接内部 VipServer 环境。
- `DecodeBucketSchedulingTest` 用每桶一个 consumer 和受限的 D 容量验证阻塞期间另一桶先交付、取消归还 P 名额、桶内选择有容量的节点优先于抢占、以及不同桶只能返回各自的 victim。另有一次 P 摘流重选：请求使用替代 P，保留原绝对截止时间，等原桶恢复后从原桶交付。
- 最终 175 项定向测试通过；全 reactor Spotless 通过。开发期间的全量运行共报告 2233 项，1 项失败、3 项跳过：`KvcmMetaServiceClientTest.pooledQueriesKeepOtherConnectionResponsiveWhenOneClientEventLoopIsBlocked` 在未修改的基线上同样失败，在分支版本单独重跑通过。
- Standards 复核：移除仅测试使用的无池过滤选择入口、补齐队列和选择器的 Javadoc，拆开配置校验与 group 赋值，未遗留规范项。
- `EndpointBucket + constraint.input_tokens` 替换排他上界草案后，实测 8191/8192 在两个输出预算下仍命中预期 D。约束整理到 `dao.constraint` 后重新 clean 编译，100 项定向测试及全 reactor Spotless 通过，含范围交叠时首项优先和默认桶覆盖区间外输入。

### Spec 复核：基线 RETURN 抢占的两个发布窗口

两项都在**未修改的 `1031a118`** 单池下通过控制并发顺序分别复现，不是跨桶选路，但意味着上述发布/回滚的理想语义并非基线在所有时序下都具备：

1. 抢占请求的 `permit.dispatch()` 已成功、`request.publish()` 尚未成功时取消：响应没有 victim ID，原 victim 却仍被标记，下一次无法再抢占它。
2. 低优请求在空 D 完成 `reserveIfEmpty`、尚未发布时，第二个消费者可以先向高优请求返回该低优请求的 ID，之后低优请求仍可成功发布。

分桶改变的是候选范围和队列归属，不改变上述单池事务时序。桶隔离已验证；若要求在这两个窗口也满足发布/回滚保证，需要单独调整旧单池的抢占事务并验收。为遵守“单桶沿用现有逻辑”的范围，未把该改动混入本次实现。
