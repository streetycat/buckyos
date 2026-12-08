# MockProvider metadata 云更新测试

对应 [buckyos/buckyos#802](https://github.com/buckyos/buckyos/issues/802)。通过真实 Metadata Cloud 发布器签名发布，从客户端执行 AICC 公共调用，并核对 Mock 的原生请求和结果。测试数据不使用真实模型 Key。

## 组成与范围

- `catalog.ts` / `supplemental.ts`：归一化旧协议契约中的 Adapter ID，补充当前协议客户端操作；通过 `protocol_adapter.list` 检查 Adapter × operation × API 类型覆盖缺口。
- `mock.ts`：单进程服务。`/mock/cell/<cell-id>/...` 为不可变协议契约挂载；`/mock/provider/<profile>/...` 服务已发布 Provider 的发现/原生请求；`/mock/probe/v1|v2/...` 服务 metadata 生命周期探针。
- `fixtures.ts`：从仓库 metadata 生成模拟环境基线，并生成文件、模型、精确规则、pattern、身份映射、variant、Profile 的增删改版本。
- `publisher.ts`：调用现有 `provider-metadata-cloud lock/validate/publish --allow-delete`，读取真实签名快照，对比客户端生效对象 ID 和发布者。
- `runner.ts`：串行执行；热更新期间不 reload，之后单独测重建。生成调用、请求、快照、产物证据。
- `test/aicc_test/install-mock-cloud-test.py`：安装 systemd unit，向现有 `post_gateway.yaml` 幂等加入 `/mock/*` 转发。

协议调用采用独立云端 Profile/Driver/Rules，保留原 Provider 对应的模型语义和匹配规则，明确选择客户端/operation，避免内置回退掩盖测试。基线中原有 Known Provider 的地址、区域地址和 operation 地址也改为 Mock。

增删改集中使用独有的 `cloudtest-802-*` 探针：向量接口用固定 `[1,0,0]` / `[2,0,0]` 验证更新，variant 用 Responses 的 low/high 参数和固定文本验证。文件内始终保留可调用的对照条目。**生命周期测试与全协议调用矩阵分别统计，不宣称执行了每个协议与每项变更的笛卡尔积。** `--adapter` 过滤协议调用；生命周期用例的 Adapter 是 `openai-embeddings`（variant 同时使用 `openai-responses`）。

Mock V1/V2 在进程启动时同时提供，发布过程中不修改响应逻辑。合法删除、悬空引用拒绝、规则兜底、三类关联删除、恢复、重复检查都执行调用断言。另有 `source-fallback` 验证云端 Driver 撤回后回退 preinstalled，以及 `ingress.openai` 验证 OpenAI 对外入口的模型列表、聊天和向量随更新改变。

Rules / pattern 的 V2 探针将目标模型从 OpenAI Embeddings 切换到已注册的 AICC kRPC `embedding.text`，返回 V2 向量；对照模型仍走 OpenAI。两个协议端点均提前启动，不使用 Embeddings 编码器禁止的任意参数覆盖来制造版本变化。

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

安装器只添加带标记的 Mock 路由，保留原 `/aicc/*` 和其他 Gateway 逻辑。重启命令会重启测试 Zone，首次部署时执行即可。Mock 监听 loopback:18082，外部仍通过统一域名访问。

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

# 每个 Adapter 一次基本调用，全部生命周期用例的热更新轮
./test/aicc_test/mock-cloud-test run --suite smoke

# 全协议/API/operation、流式/异步契约，三种实例状态
./test/aicc_test/mock-cloud-test run --suite full

# 仅重跑模型条目删除（默认 smoke；full 可执行三个状态）
./test/aicc_test/mock-cloud-test run --case model-delete --suite full

# 仅重跑一个状态，或一个协议
./test/aicc_test/mock-cloud-test run --case variant-update.hot
./test/aicc_test/mock-cloud-test run --adapter bailian-responses --suite full

# 查看 plan.json 的完整 protocol.<cell-id> 后可精确重跑该 ID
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
- 正向调用检查 typed 输出和 Mock 记录；负向调用不能产生目标推理请求。模型发现/轮询单独记录。
- 媒体读取通过 AICC artifact/open（支持 url 和 obj_id），检查非空内容及固定 fixture SHA-256。仓库包含 1 秒、16×16 的蓝色视频 fixture；可用 ffmpeg 重新生成：`ffmpeg -f lavfi -i color=c=blue:s=16x16:r=1 -t 1 -c:v libx264 -pix_fmt yuv420p -movflags +faststart video.mp4`。
- failed / not_run 分开记录，初始化失败也生成报告及未执行清单。
- 当前产品可能在 Known Provider 更新/删除后继续保留已有 Profile。相关 hot 用例按预期新行为判失败并保留证据，不通过 reload 把它改判通过；后续重建与恢复结果也记录。
- 实例显式 base_url 会覆盖 Known Provider 默认地址。Known Provider 修改探针同时修改凭据头，验证 Profile 变化；不会将保留显式实例地址误报成地址热更新缺陷。

## 本地验证

```bash
deno check --node-modules-dir=auto test/aicc_test/cloud_update/cli.ts
deno test --node-modules-dir=auto --allow-all test/aicc_test/cloud_update/system.test.ts

# 使用真实发布器做临时目录中的签名发布、增删改及恢复测试
PROVIDER_METADATA_CLOUD_BIN=/absolute/path/provider-metadata-cloud \
  deno test --node-modules-dir=auto --allow-all test/aicc_test/cloud_update/system.test.ts

# 用生产目录编译器校验所有生成版本（不需要网络）
./test/aicc_test/mock-cloud-test export-fixtures --config /path/to/local-test-config.json
cd src
AICC_CLOUD_FIXTURE_BUNDLE=/absolute/report_dir/fixture-bundle.json \
AICC_CLOUD_REGISTRY_OUTPUT=/absolute/report_dir/registry.json \
  cargo test -p aicc cloud_update_generated_catalogs -- --ignored --nocapture
```

最后一项为显式 ignored 集成测试，因为需要 TypeScript 生成器先输出 bundle。它校验生成目录与真实 schema/交叉引用，故意悬空引用的版本必须被拒绝。此校验、Mock 自测和发布器自测都不能代替测试服务器上的 full 客户端验收。

还可在本地启动 `serve`，用相同 config（`mock_url` 设为实际可达的本地 Mock 地址）重新 export-fixtures，再运行 `cargo test -p aicc cloud_update_embedding_calls -- --ignored --nocapture`。该测试使用真实运行时收敛、CallResolver、协议编码器、HTTP transport 和解码器，验证 V1 → V2 → 删除模型 → 恢复的调用行为；不依赖完整 Zone。
