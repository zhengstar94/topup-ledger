[English](README.md) | [简体中文](README.zh-CN.md)

# topup-ledger

[![CI](https://github.com/zhengstar94/topup-ledger/actions/workflows/drill.yml/badge.svg)](https://github.com/zhengstar94/topup-ledger/actions/workflows/drill.yml)

`topup-ledger` 是一个可以在本地运行的电子钱包充值与支付账本示例，基于 Spring Boot 3.4、PostgreSQL 16 和 Kafka 3.9 构建。

当用户发起充值后，如果支付渠道超时、重复通知，甚至消息队列发生故障，系统如何保持账务记录与钱包余额的一致性？如果渠道记录和内部账本不一致，又该如何发现并处理差异？这个项目通过可运行的业务流程与自动化故障演练来探索这些问题。

全部运行在本地模拟渠道与合成数据之上，不包含生产级鉴权与部署加固。

## 核心功能

- **充值、全额冲正与钱包转账**：基于复式记账分录与幂等键。
- **事务性 Outbox 与 Kafka 投递**：支持有界自动重试、人工重放，以及幂等的钱包动态投影。
- **渠道结算对账**：导入模拟渠道日终文件，在截止前后定位并分类差异。
- **四眼复核差异处置**：运行在独立的数据库角色（`ledger_recon_app`）下，无法写入账本表。
- **只读控制台**（`console.html`）：查看钱包余额、差异工单与单笔订单时间线。

暂不打算本地启动？可以先看 [架构说明](docs/architecture.md)，三分钟了解充值、故障恢复与对账的整体链路。

## Quick start

以下命令均在仓库根目录执行。需要 Docker（含 Compose v2）和 Bash（Java 21 与 Maven 均在容器内运行；下方手工 API 教程另需 `curl`）。

**1. 启动本地环境**（PostgreSQL、Kafka、账本服务与模拟渠道）。首次运行需要拉取镜像并在容器内构建，通常耗时几分钟；请确保本机 `8080` 和 `8090` 端口空闲：

```sh
./scripts/up.sh
```

**2. 打开只读控制台**：访问 `http://localhost:8080/console.html`（初次启动时页面为空，可展开下方教程创建第一笔充值）。

<details>
<summary>通过 API 体验一笔充值流程（正常流程）</summary>

开始前请先注意（模拟渠道会在约 1 秒后将每笔充值确认为成功；故障与差异场景由 `./scripts/drill.sh` 演练覆盖）：

- 所有命令请在**同一个终端会话**中执行，便于复用 `WALLET_ID`、`MERCHANT_REF` 等变量。
- 将每一步的占位符替换为上一步接口**实际返回的值**。
- 每笔新充值请自行指定一个新的唯一 `IDEMPOTENCY_KEY`。

**1. 创建钱包** — 创建一个初始余额为 `0` 的新钱包，记下返回的 `walletId`：

```sh
curl -fsS -X POST http://localhost:8080/api/wallets -H 'X-Client-Id: demo'
```

**2. 发起充值** — 模拟向该钱包充值（默认 USD 下，`1500` 美分，即 15.00 USD），生成一笔初始状态为 `PENDING` 的充值订单，记下返回的 `topupId` 和 `merchantReference`：

```sh
WALLET_ID="replace-with-walletId"
IDEMPOTENCY_KEY="replace-with-unique-key"
curl -fsS -X POST http://localhost:8080/api/topups \
  -H 'X-Client-Id: demo' \
  -H "Idempotency-Key: ${IDEMPOTENCY_KEY}" \
  -H 'Content-Type: application/json' \
  -d "{\"walletId\":${WALLET_ID},\"amount\":1500,\"channel\":\"SIMPAY\"}"
```

**3. 确认到账** — 模拟渠道约 1 秒后回调确认。查询订单确认状态已变为 `"status":"SUCCEEDED"`（若仍为 `PENDING`，稍等 1 秒重试），并记下 `channelCompletedAt` 中的 UTC 日期（`YYYY-MM-DD`）：

```sh
TOPUP_ID="replace-with-topupId"
MERCHANT_REF="replace-with-merchantReference"
curl -fsS "http://localhost:8080/api/topups/${TOPUP_ID}" -H 'X-Client-Id: demo'
```

**4. 检查账务与动态** — 核对钱包余额已变为 `1500`，并查看 Kafka 消费端异步生成的充值动态（应出现一条 `TOPUP_SUCCEEDED` 记录；如刚确认时为空，稍等片刻再查）：

```sh
curl -fsS "http://localhost:8080/api/wallets/${WALLET_ID}" -H 'X-Client-Id: demo'
curl -fsS "http://localhost:8080/api/wallets/${WALLET_ID}/activity" -H 'X-Client-Id: demo'
```

**5. 执行渠道对账** — 使用第 3 步记下的 UTC 日期导入模拟渠道结算文件，与内部账本比对，记下返回的 `batch.batchId`：

```sh
SETTLEMENT_DAY="YYYY-MM-DD"
curl -fsS -X POST http://localhost:8080/api/ops/reconciliation/batches \
  -H 'X-Client-Id: demo' \
  -H 'Authorization: Bearer local-demo-ops-token-operator-a-0001' \
  -H 'Content-Type: application/json' \
  -d "{\"channel\":\"SIMPAY\",\"settlementDay\":\"${SETTLEMENT_DAY}\"}"
```

**6. 查看完整记录** — 核对该订单对账判定为 `MATCHED`，拉取同一 `merchantReference` 的全链路追踪记录，并可在浏览器打开 `http://localhost:8080/console.html?ref=<merchantReference>` 查看控制台时间线：

```sh
BATCH_ID="replace-with-batch.batchId"
curl -fsS "http://localhost:8080/api/ops/reconciliation/batches/${BATCH_ID}/judgments" -H 'X-Client-Id: demo'
curl -fsS "http://localhost:8080/api/ops/trace/${MERCHANT_REF}" -H 'X-Client-Id: demo'
```

</details>

**3. 可选：运行自动化故障演练**（全部 53 项演练及全局账务核账，也可按模块运行，例如 `./scripts/drill.sh m1`）。无需预先执行 `up.sh`——演练使用独立数据库（涉及 Kafka 时使用独立 topic），不会填充或覆盖手工演示数据；但 Kafka 停机演练会重启共享 broker 容器，请与手工体验分开执行：

```sh
./scripts/drill.sh
```

**4. 清理环境** — 停止容器并删除数据卷：

```sh
./scripts/down.sh
```

## 深入阅读

CI 在真实 PostgreSQL 与 Kafka 上运行 117 项自动化正确性门禁（`.github/workflows/drill.yml`）。架构、设计取舍、实测证据与独立性能实验均在 `docs/` 中：

- [架构说明](docs/architecture.md) 与 [数据模型](docs/data-model.md)
- [状态图](docs/state-diagrams.md) 与 [对账判定矩阵](docs/reconciliation-matrix.md)
- [设计取舍（ADR）](docs/adr.md) 与 [OpenAPI 规格](docs/openapi.yaml)
- [全局核账不变量](docs/invariants.md) 与 [实测证据](docs/evidence.md)
- [形式化验证（TLA+ / TLC）](docs/formal-verification/outbox-tla/README.md) — Outbox 租约、token fencing 与重放的有界模型
- [性能实测](docs/performance.md)
- [已知限制](docs/known-limitations.md)
