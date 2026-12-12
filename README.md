# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 消息撤回与整改更正

投递状态显式流转为 `待领取 → 已领取 → 已完成`；尚未实际交付节点的待领消息可撤回为 `已撤回`，撤回后不可逆转。

- `POST /api/dispatch/receive`：接收方排队收件答复，只代表消息进入接收队列，返回 `receive_token`，尚未实际交付节点承办。
- `POST /api/dispatch/claim`：节点凭 `receive_token` 实际领取（也支持无 token 的通用领取）。已撤回消息按撤回回执返回 HTTP 409 阻止承办；已实际送达的消息租约到期也不会退回待领池，只允许凭原收件答复就地续约。
- `POST /api/dispatch/recall`：按 `reference` 撤回**待领取**（含只有排队收件答复）的消息，生成持久化撤回回执。已经实际交付节点（`已领取`）或已签收（`已完成`）的消息返回 409，保留最后一次签收。重复撤回幂等返回原回执（`replayed=true`）。
- `GET /api/dispatch/recall-receipts/{reference}`：查回撤回回执。
- `POST /api/dispatch/jobs` 支持 `report_ref`（整改报告编号）、`supersedes`（被替代的原业务编号）登记更正版。更正版是独立新行，领取时获得全新租约与 token，不继承旧消息租约；旧消息 token 不能核销更正版。
- `GET /api/dispatch/jobs/trace/{reference}`：回放一条消息的完整办理轨迹（登记、收件、实际送达、撤回请求/回执、签收）。
- `GET /api/dispatch/workbench?report_ref=`：整改工作台按整改报告编号关联原消息与受理接口实际交付的业务编号，每个业务编号独立成行，分别核实旧通知是否送达、哪份新通知实际送达，不因共用报告编号混在一起。

`GET /api/dispatch/jobs` 支持 `reference`、`report_ref`、`state` 过滤。
