# MockProvider metadata 云更新测试

对应 [buckyos/buckyos#802](https://github.com/buckyos/buckyos/issues/802)。通过真实 Metadata Cloud 发布器签名发布，从客户端执行 AICC 公共调用，并核对 Mock 的原生请求和结果。测试数据不使用真实模型 Key。

## 组成与范围

- `catalog.ts` / `supplemental.ts`：归一化旧协议契约中的 Adapter ID，补充当前协议客户端操作；通过 `protocol_adapter.list` 检查 Adapter × operation × API 类型覆盖缺口。
- `mock.ts`：单进程服务。`/mock/cell/<cell-id>/...` 为不可变协议契约挂载；`/mock/provider/<profile>/...` 服务已发布 Provider 的发现/原生请求；`/mock/probe/v1|v2/...` 服务 metadata 生命周期探针。
- `fixtures.ts`：从仓库 metadata 生成模拟环境基线，并生成文件、模型、精确规则、pattern、身份映射、variant、Profile 的增删改版本。
- `pricing_fixtures.ts` / `pricing_suite.ts` / `pricing_account.ts`：pricing 版本、调用与结算断言、独立计费 Token 和中断恢复。
- `publisher.ts`：调用现有 `provider-metadata-cloud lock/validate/publish --allow-delete`，读取真实签名快照，对比客户端生效对象 ID 和发布者。
- `runner.ts` / `selection.ts`：统一生成计划、执行清单及初始化失败时的未执行清单；串行执行，热更新期间不 reload，之后单独测重建。生成调用、请求、快照、产物证据。
- `test/aicc_test/install-mock-cloud-test.py`：安装 systemd unit，向现有 `post_gateway.yaml` 幂等加入 Mock 与必要原生路径的转发。

协议契约用例 `protocol.*` 使用独立云端 Profile/Driver/Rules，显式选择客户端/operation，保留 Model Driver 的 `protocol_family_id` 及相应 schema revision。它们验证具体协议的编码、传输、解码和产物读取。

真实配置用例 `provider.*` 克隆 OpenAI、Gemini、MiniMax、OpenRouter、百炼、豆包的 Known Provider 和完整 Rules，只调整测试命名空间及 Mock 地址；保留默认/额外客户端、每客户端凭据、发现方式、精确规则、pattern 和 variant，继续使用原始 Model Driver。不会把发现方式换为 catalog-only，也不强制绑定协议。基线的默认地址、区域地址、客户端地址模板、软件签名探测地址及 operation 地址均限制在 Mock。默认/额外客户端是否正确选择，通过 `route.resolve` 和实际原生请求共同验证。

增删改集中使用独有的 `cloudtest-802-*` 探针：向量接口用固定 `[1,0,0]` / `[2,0,0]` 验证更新，variant 用 Responses 的 low/high 参数和固定文本验证。文件内始终保留可调用的对照条目。**文件/条目完整增删改与全协议矩阵分别统计，不执行全部维度的笛卡尔积。** 公共探针仍覆盖三类 metadata 的文件/条目 CRUD × 已启用、已配置禁用、未创建三种状态。每个 adapter 另有 `lifecycle.<adapter>`：实例先在目标模型不存在时启用，再发布添加、修改为 exclude、删除条目、恢复；各阶段执行实际调用，同文件对照模型始终可调用，期间不 reload。修改阶段用“原来可调用，更新后明确不可调用”验证客户端变化；V1→V2 成功返回值和请求参数变化由公共 Rules/variant/客户端模板探针验证。`--adapter` 同时过滤协议、adapter 生命周期、真实 Provider 和在途请求用例；pricing 专项归入 `openai-responses`。

当前计划包含 25 个 adapter、235 个协议 cell、41 项公共变更、25 组 adapter 热更新、10 个真实 Provider 配置用例、2 个在途请求用例和 3 个其他用例；另外包含 36 个 pricing 用例（11 项变更 × 3 种实例状态，加价格覆盖和两个在途场景），full 共 435 项，smoke 共 121 项；以 `plan.json` 的实际清单为准。

Mock V1/V2 在进程启动时同时提供，发布过程中不修改响应逻辑。合法删除、悬空引用拒绝、规则兜底、三类关联删除、恢复、重复检查都执行调用断言。另有 `source-fallback` 验证云端 Driver 撤回后回退 preinstalled，以及 `ingress.openai` 验证 OpenAI 对外入口的模型列表、聊天和向量随更新改变。

重构相关用例还包括：

- `model-family-add/update/delete`、`rule-client-override/delete`、`extra-client-add/delete`：不指定 operation 时，修改 Model Driver 的协议家族触发 OpenAI Embeddings → AICC kRPC；再用规则级客户端覆盖家族优先选择。
- `profile-update` / `known-file-update`：仅改变认证描述，地址保持不变；`client-template-update` 单独修改默认客户端模板；`extra-client-template-update` 单独修改额外客户端模板，检查实际请求路径；`instance-address-pinned` 检查显式实例地址不受 Profile 默认地址更新影响。客户端模板采用 Known Provider schema_revision 3，模型协议家族采用 Model Driver schema_revision 2。
- `identity.upstream-model`：发现名称为 `cloudtest-802:tag`，客户端使用规范化的 `cloudtest-802-tag`；云端修改/删除身份映射，验证 origin 的变化，并核对实际发送给上游的仍是原始带冒号名称。
- `inflight.stream` / `inflight.background`：Mock 分别停在第一个 SSE 事件之后、异步轮询响应之前。暂停期间先发布模型 exclude，再删除该模型条目，两次更新后的新调用都必须拒绝；释放后旧调用及其产物必须成功，最后恢复模型验证新调用。暂停控制只控制时序，不修改响应版本。

客户端公开 `execution_mode` 仅发送 `immediate` / `stream`。计划中的 `background` 表示原生异步协议场景，通过对应 operation 发起，不能作为公开 API 的 execution_mode 发送。

Rules / pattern 的 V2 探针将目标模型从 OpenAI Embeddings 切换到已注册的 AICC kRPC `embedding.text`，返回 V2 向量；对照模型仍走 OpenAI。两个协议端点均提前启动，不使用 Embeddings 编码器禁止的任意参数覆盖来制造版本变化。

## Pricing 云更新覆盖

`provider_pricing` 在原三类 metadata 测试之外单独执行，不把“文件接收成功”视为价格已生效。`pricing.*` 包括：

| 场景 | 调用和计费断言 |
| --- | --- |
| `file-add/update/delete`、`entry-add/update/delete` | 三种实例状态；修改价格后新调用使用新价，删除后收费调用明确返回 `resource_not_permitted` / `reason=unpriced`，免费策略仍可调用且成本保持未知；文件内和其他文件的控制价格按各自范围保持有效 |
| `entry-fallback` | 删除第一个匹配条目后使用下一个条目，核对实际成本及价格来源 |
| `url-mismatch` | HTTPS 地址的路径不匹配时不套用价格；不能用同一 Provider 在其他地址的价格 |
| `explicit-zero` | 零价是明确的零成本和免费状态，与缺价区分 |
| `invalid-price`、`http-rejected` | 负数价格、HTTP 匹配地址的候选快照被拒绝，保留旧版价格、调用与计费 |
| `credit-override` | 显式 Credit 价格覆盖按 Provider 成本换算的扣费；云价格变更影响实际成本但不覆盖本地 Credit 定价，删除云价格也不抹掉显式 Credit 价格；移除覆盖后验证缺价及恢复 |
| `inflight.stream/background` | 流式首事件或异步 OCR 轮询处暂停；期间更新、删除价格。新调用使用新价或因缺价拒绝，旧调用完成后仍按原价格结算 |

Mock 始终返回 1,000,000 input tokens、0 output tokens，不返回自报成本或自报费用，输入内容很小。测试价格使用专用测试币种 XTS，每百万输入 Token 的基准价由 0.01 改为 0.02；测试换算率是每 XTS 100 Credit，因此应分别产生 0.01 / 0.02 XTS 的 Provider 成本和 1 / 2 Credit 的扣费。断言不依赖调用前的估算成本。

每次成功调用同时检查：实际 Mock 请求及 usage、`usage.query` 的 `finance_snapshot_json`（含 `provider_basis` 来源、基准值）、Credit 状态和金额、唯一一条 Credit 流水、账户余额差。立即完成的外部调用还检查公开返回的 `cost` 为实际扣除的 CREDIT。恢复后重复同一个 idempotency key，任务和余额必须保持不变。收费失败不能用超时、连接错误或普通 Provider 错误代替预期缺价错误。热更新断言先于 reload，失败保留；之后另测重建和恢复。

### HTTPS 前提

当前生产 pricing schema 只允许 HTTPS `base_urls`，且 scheme、host、port、path 都参与匹配。HTTP 不能用于正向计价测试。云更新入口和普通协议 Mock 仍可保持原来的 HTTP；仅将计价模型地址配置为同域名的 HTTPS：

```json
"mock_url": "http://metadata-cloud.test",
"pricing_mock_url": "https://metadata-cloud.test"
```

`pricing_mock_url` 默认把 `mock_url` 的 scheme 改为 HTTPS，也允许同一 hostname 的其他 TLS 端口。Gateway 的该 HTTPS 入口需要把 `/mock/*` 转发给同一个 Mock，证书须由 Runner 和被测 AICC 信任；安装脚本添加路由，不生成或安装 TLS 证书。先验证 `curl --fail https://metadata-cloud.test/mock/__mock/health` 返回 `pricing_usage`。Runner 在修改 pricing 测试设置和创建计费 Token 之前检查此入口，失败不会跳过计价用例或把覆盖标为通过。

原基线中官方 Provider 的 pricing 文件仍保留原始官方地址；它们与普通 HTTP Mock 不匹配，只用于发布和目录校验。专项测试为独立 `cloudtest-802-pricing*` Provider 构建与 HTTPS Mock 精确匹配的 pricing，不把官方价格强行套到 HTTP Mock，也不放宽生产 schema。

### 账户、恢复与报告

Runner 创建仅授权两个 pricing 测试实例的独立 Group API Token 和策略，为其独立账户记入 10,000 测试 Credit；不修改现有用户的余额、用户类型策略或模型价格。只临时设置 XTS 换算率，保留其他币种；显式 Credit 覆盖也只使用测试 exact model key。结束时先完成/取消任务，再将测试账户余额调回零、撤销 Token、删除测试策略和覆盖、恢复 XTS 原值。充值、消费和清零流水保留用于审计，不删除账本。

`state_dir/pricing-recovery.json` 是 0600 的恢复日志，不保存 API Key；初始化时检测到它会要求先 reset。reset 可以处理 Token 创建成功但响应丢失的中断状态；账户清零进度会先持久化，再撤销 Token，因此撤销响应丢失也能继续恢复。检测到 XTS 或测试价格覆盖被并发修改时不覆盖新值，保留日志并返回失败，需核对修改后再恢复。任务取消失败时保留计费恢复日志，避免提前清零仍可能结算的账户。

每个 `pricing.*` 用例的 `evidence.json` 包含签名快照检查结果、成本和来源、流水、余额、控制调用、重建与恢复结果；`client-result.json` 同步保存调用证据。`coverage.json.pricing` 单独列出 required / selected / passed，只有完整 36 项通过才将 pricing.complete 设为 true；协议覆盖通过不会代替 pricing 覆盖。

## 首次部署到测试服务器

需要 Deno 2、现有 Metadata Cloud 二进制/配置/签名身份，以及已运行的 BuckyOS 测试 Zone。Runner 在发布服务器执行，直接操作发布 inbox；被测客户端通过可达 Gateway URL 访问。不要在包含真实 Provider 工作负载的 Zone 执行：Runner 会暂时用测试实例替换 AICC settings，结束后恢复。

1. 将本仓库放到测试服务器，例如 `/srv/buckyos`。运行账号需要读取源码、执行 Deno、写入测试状态/报告、写入发布 inbox，以及使用原发布签名身份。建议使用已有 `provider-metadata` 账号。先以该账号运行一次 `plan` 完成 Deno 缓存准备；`test/aicc_test/node_modules` 需要可写。
2. 复制 `config.example.json` 到 `/etc/aicc-mock-cloud/config.json`。核对 `publisher.binary/config/inbox` 与原服务器的实际路径，`inbox` 必须等于原 cloud 配置的 `inbox_dir`。配置文件不写密码/Token。
3. 确保 `metadata-cloud.test` 指向测试服务器，客户端已信任原发布者并订阅 `source_url`。本系统沿用该身份，不重新生成或替换发布密钥。
4. 安装模拟服务与 Gateway 路由。以下命令在测试服务器仓库根目录执行，按实际路径替换 Deno：

```bash
sudo "$(command -v uv)" run --no-project --with pyyaml python \
  test/aicc_test/install-mock-cloud-test.py \
  --config /etc/aicc-mock-cloud/config.json \
  --user provider-metadata --deno /usr/local/bin/deno --start \
  --restart-command systemctl restart buckyos
```

安装器添加带标记的 `/mock/*` 路由，以及 MiniMax 原生 `/v1/t2a_v2`、`/v1/speech_to_text`、`/v1/image_generation`、`/v1/music_generation`、视频提交/轮询和文件读取路径。MiniMax 编码器以 origin 为基准生成这些路径，不能假定 `/mock/cell/*` 前缀总被保留；Runner 在每轮固定选择该测试契约，Mock 记录实际 `wire_path`。这些路由限定在测试域名内，保留原 `/aicc/*` 和其他 Gateway 逻辑。重启命令会重启测试 Zone，首次部署时执行即可。Mock 监听 loopback:18082，外部仍通过统一域名访问。

5. 在测试期间暂停同一 inbox 的定时发布，防止与文件写入/发布交错。可由操作员暂停 `provider-metadata-publish.timer`；也可在配置中使用 `before_run` / `after_run` 命令数组（每个命令是 argv 数组，不执行 shell）。要使用自动 hook，运行账号需要对应非交互执行权限。
6. 提供客户端会话凭据，执行 setup。账号为测试 Zone 的 owner；SSH 登录密码和 Zone owner 密码不是同一个概念。

```bash
read -rsp 'Zone owner password: ' BUCKYOS_TEST_PASSWORD; echo
export BUCKYOS_TEST_PASSWORD
export AICC_MOCK_CLOUD_CONFIG=/etc/aicc-mock-cloud/config.json
./test/aicc_test/mock-cloud-test setup
```

如果以 `sudo -u provider-metadata` 执行，使用 `--preserve-env=BUCKYOS_TEST_PASSWORD,AICC_MOCK_CLOUD_CONFIG` 保留这两个环境变量。也支持 `BUCKYOS_TEST_SESSION_TOKEN` 和 `BUCKYOS_TEST_SUDO_TOKEN`；长时间运行建议提供用户名/密码以自动续期。

`setup` 检查/启动 Mock，发布基线，触发客户端 check，并要求该 source 返回 accepted/unchanged。如果 Gateway 路由、订阅或信任尚未配置，setup 明确失败。`setup` 不会替换客户端信任表。

## 操作

```bash
# 离线查看覆盖计划，不需要密码或运行中的 BuckyOS
./test/aicc_test/mock-cloud-test plan

# 每个 Adapter 的基本调用和条目热更新、真实配置、在途调用、公共变更及 pricing 热更新轮
./test/aicc_test/mock-cloud-test run --suite smoke

# 全协议/API/operation、流式/异步契约，公共变更覆盖三种实例状态
./test/aicc_test/mock-cloud-test run --suite full

# 仅重跑模型条目删除（默认 smoke；full 可执行三个状态）
./test/aicc_test/mock-cloud-test run --case model-delete --suite full

# 仅重跑一个状态，或一个协议
./test/aicc_test/mock-cloud-test run --case variant-update.hot
./test/aicc_test/mock-cloud-test run --adapter bailian-responses --suite full

# 查看 plan.json 的完整 protocol.<cell-id> 后可精确重跑该 ID
./test/aicc_test/mock-cloud-test run --case lifecycle.minimax-media
./test/aicc_test/mock-cloud-test run --case provider
./test/aicc_test/mock-cloud-test run --case inflight.stream
./test/aicc_test/mock-cloud-test run --case pricing --suite full
./test/aicc_test/mock-cloud-test run --case pricing.entry-update.hot
./test/aicc_test/mock-cloud-test run --case pricing.inflight.background
./test/aicc_test/mock-cloud-test run --case identity.upstream-model
./test/aicc_test/mock-cloud-test run --case client-template-update.hot
./test/aicc_test/mock-cloud-test run --case source-fallback
./test/aicc_test/mock-cloud-test run --case ingress.openai

# 发布基线、取消遗留任务、恢复中断前设置、清空 Mock 状态
./test/aicc_test/mock-cloud-test reset
```

所有命令都可显式传 `--config <path>`。成功退出码为 0；失败、未执行用例或 cleanup 失败为非 0。单例/Adapter 过滤运行在报告里标记为 filtered，不代表全套验收通过。

Runner 的 `state_dir/run.lock` 防止并行修改同一测试环境。中断后先确认旧进程已退出：

```bash
./test/aicc_test/mock-cloud-test unlock --force
./test/aicc_test/mock-cloud-test reset
```

锁仍有存活 owner 时不会被删除。`settings-original.json` 是权限 0600 的恢复日志，包含原设置，不能上传；正常恢复后删除。`tasks.json` 保留需要清理的任务。reset 不会停止 systemd Mock 服务。测试结束后恢复原定时发布任务。

调用前为独有测试实例写入有限时段的 Mock quota truth，避免“没有配额数据”遮蔽协议结果；只涉及测试命名空间，恢复时删除，遗留项记在 `quota-keys.json`。`app_id` 应与客户端 Token 的应用一致，默认 `control-panel`。未创建和已配置但禁用两轮分别通过 `provider.add`、`provider.update` 启用，记录管理接口结果；热更新轮不执行这些操作。

## 判定与报告

每轮在 `report_dir/<run-id>/` 输出：

```text
summary.html
report.json
manifest.json
coverage.json
cases/<case-id>/
  evidence.json
  published-diff.json
  feed-status.json
  client-result.json
  mock-requests.json
  artifact-digests.json
```

- 真实客户端 source outcome、发布者和对象 ID 必须与刚签发的快照一致；本地覆盖/其他发布者遮蔽会失败。
- 收敛检查同时要求 runtime `provider.catalog.generation` 追上 feed；允许库存失败的删除场景不强求 applied_seq 追平。
- 协议和真实配置调用同时检查 `route.resolve` 的实际 adapter/operation、typed 输出和 Mock 原生请求；声明的协议覆盖不能代替实际调用覆盖。
- 负向调用要求结构化 AICC 错误码为 `no_candidate_model`、`no_provider_available`、`unsupported_operation` 或 `resource_not_permitted`（排除 unpriced），且不产生推理请求，并检查对照模型可调用。超时、配额、网络、通用 Provider 错误不能判为删除成功。创建/启用失败只有明确指出当前 Profile 未注册时才可作为预期结果，其他管理接口失败均判失败。模型发现/轮询单独记录。
- 媒体读取通过 AICC artifact/open（支持 url 和 obj_id），检查非空内容及固定 fixture SHA-256。仓库包含 1 秒、16×16 的蓝色视频 fixture；可用 ffmpeg 重新生成：`ffmpeg -f lavfi -i color=c=blue:s=16x16:r=1 -t 1 -c:v libx264 -pix_fmt yuv420p -movflags +faststart video.mp4`。
- failed / not_run 分开记录，初始化失败也生成报告及未执行清单。
- 当前产品可能在 Known Provider 更新/删除后继续保留已有 Profile。相关 hot 用例按预期新行为判失败并保留证据，不通过 reload 把它改判通过；后续重建与恢复结果也记录。
- 实例显式 base_url 覆盖 Known Provider 默认地址。默认地址、客户端模板、认证描述分开修改，避免单个字段生效掩盖另一字段未更新。热更新失败与随后重建结果分开记录。

## 本地验证

```bash
deno check --node-modules-dir=auto test/aicc_test/cloud_update/cli.ts
deno test --node-modules-dir=auto --allow-all test/aicc_test/cloud_update/system.test.ts test/aicc_test/cloud_update/pricing.test.ts

# 使用真实发布器做临时目录中的签名发布、增删改及恢复测试
PROVIDER_METADATA_CLOUD_BIN=/absolute/path/provider-metadata-cloud \
  deno test --node-modules-dir=auto --allow-all test/aicc_test/cloud_update/system.test.ts test/aicc_test/cloud_update/pricing.test.ts

# 用生产目录编译器校验所有生成版本（不需要网络）
./test/aicc_test/mock-cloud-test export-fixtures --config /path/to/local-test-config.json
cd src
AICC_CLOUD_FIXTURE_BUNDLE=/absolute/report_dir/fixture-bundle.json \
AICC_CLOUD_REGISTRY_OUTPUT=/absolute/report_dir/registry.json \
  cargo test -p aicc cloud_update_generated_catalogs -- --ignored --nocapture
```

最后一项为显式 ignored 集成测试，因为需要 TypeScript 生成器先输出 bundle。它校验生成目录与真实 schema/交叉引用，故意悬空引用的版本必须被拒绝。此校验、Mock 自测和发布器自测都不能代替测试服务器上的 full 客户端验收。

还可在本地启动 `serve`，用相同 config（`mock_url` 设为实际可达的本地 Mock 地址）重新 export-fixtures，再运行 `cargo test -p aicc cloud_update_embedding_calls -- --ignored --nocapture`。该测试使用真实运行时收敛、CallResolver、协议编码器、HTTP transport 和解码器，从真实 runtime/inventory 获取 binding、每客户端地址、凭据和 upstream_model_id，验证 V1 → V2、模型家族选择、规则覆盖、规范化模型名与上游身份映射 → 删除模型 → 恢复的调用行为；不依赖完整 Zone。

Pricing 本地组件集成测试：先 export-fixtures 并启动 loopback HTTP Mock，然后执行 `AICC_CLOUD_FIXTURE_BUNDLE=/absolute/report_dir/fixture-bundle.json cargo test -p aicc cloud_update_pricing -- --ignored --nocapture`。它验证生产库存的热更新、匹配/缺价/回退、固定 Mock usage 的成本计算、独立 Token 的实际结算与流水、旧价格快照和幂等扣费。本地从 HTTP Mock 取得 usage，不绕过生产价格匹配规则；HTTPS Gateway、证书信任和完整公开调用链仍需服务器上的 full 验收。
