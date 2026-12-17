# ServerMonitor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 在 Linux 上独立采样并通过一台服务器统一发飞书。

**Architecture:** 节点持久化统计后通过 DNS 和 mTLS 上报。汇总端在事务内接收数据，独立发送消息。

**Tech Stack:** Go, TOML, bbolt, MessagePack, TLS 1.3

**Spec:** [设计](../../design.md)

## Global Constraints

Linux amd64 和 arm64 静态构建。只使用自生成测试证书及模拟飞书，不提交真实配置、身份或数据库。

## 验收顺序

每组先写测试并确认失败，实现后运行 go test ./... 再提交。

- [ ] config.go 和 cert.go 实现最小配置、覆盖、离线签发和加载。用真实握手测试角色、域名和信任链。
- [ ] monitor.go 用固定采样测试跨日、回退、阈值、恢复与累计量。检查系统真实 /proc。
- [ ] store.go 和 wire.go 验证事务、过期清理、重复上报、重连及错误帧。回环 TCP 上运行两端。
- [ ] notify.go 测试昨日汇总、缺报、合并、限流、失败重试和模拟飞书 HTTP 响应。
- [ ] main.go、部署示例和 CI 验证运行、退出、重启及双架构构建。执行 go vet ./...、go test -race ./... 和校验和检查。
