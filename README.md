# free-nodes

自动收集公开免费节点，用 mihomo 实测后生成订阅。GitHub Actions 每天更新，不依赖外部服务器。

最后更新：2026-12-26 01:01（北京时间），节点数：80

## 订阅地址

Clash / mihomo：

```
https://cdn.jsdelivr.net/gh/Jango567/free-nodes@main/sub.yaml
```

通用分享链接（每行一个）：

```
https://cdn.jsdelivr.net/gh/Jango567/free-nodes@main/sub.txt
```

v2rayN / 小火箭等 Base64 订阅：

```
https://cdn.jsdelivr.net/gh/Jango567/free-nodes@main/sub-base64.txt
```

## 说明

这些节点来自互联网公开订阅，仅做聚合、去重和连通性测试，不保证可用、速度或安全性。免费节点随时可能失效，请勿用于登录支付、邮箱等敏感账号。GitHub Actions 运行在美国，测试结果只代表当时能连通，不代表中国大陆一定可达。

若本轮实测存活节点少于 5 个，会保留上一份可用订阅，不会用空列表覆盖。

## 修改订阅源

编辑 [`scripts/sources.yml`](scripts/sources.yml)。每项包含 `name` 和 `url`。日期占位符 `{utc_date}`、`{utc_year}`、`{utc_month}`、`{utc_day}` 会按 UTC 日期展开；`fallback_yesterday: true` 时当天地址失败会再试昨天。某个源失效会被跳过。
