# keda-ai-queue-demo

配套博文：[AI 时代，你的 HPA 已经失灵了](https://www.lixueduan.com/posts/kubernetes/60-keda/)

一个最小的 KEDA + RabbitMQ 异步任务扩缩容演示，展示 KEDA 根据消息队列深度自动扩缩 worker。

## 架构

```text
POST /tasks
  API → PostgreSQL (写入任务)
  API → RabbitMQ (发布任务 ID)
  API → 返回 task ID

RabbitMQ 队列积压
  KEDA 检测到队列深度 > 阈值
  KEDA → 扩容 worker Deployment

Worker 消费队列
  标记 processing → sleep 模拟推理 → 标记 completed → ack 消息

队列清空后
  KEDA 冷却期结束 → 缩容 worker 至 0
```

## 前置条件

- Kubernetes 集群
- KEDA 已安装（`helm install keda kedacore/keda --namespace keda --create-namespace`）
- Docker 用于构建镜像

## 快速开始

### 1. 构建镜像

```bash
docker build -t keda-ai-queue-demo:latest .
```

kind 环境加载镜像：

```bash
kind load docker-image keda-ai-queue-demo:latest
```

### 2. 部署

```bash
kubectl apply -k deploy/
```

### 3. 创建任务

```bash
# 端口转发 API
kubectl port-forward -n keda-ai-demo svc/api 8080:8080

# 创建单个任务
curl -s -X POST http://127.0.0.1:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"input":"generate cat image"}'

# 批量创建任务，制造队列积压
for i in $(seq 1 20); do
  curl -s -X POST http://127.0.0.1:8080/tasks \
    -H 'Content-Type: application/json' \
    -d "{\"input\":\"task $i\"}"
  echo
done
```

### 4. 查看任务状态

```bash
curl -s http://127.0.0.1:8080/tasks/<task-id>
```

状态流转：`queued → processing → completed`

### 5. 观察扩缩容

```bash
# 观察 worker Pod 数量变化
kubectl get pods -n keda-ai-demo -l app=worker -w

# 查看 ScaledObject 状态
kubectl get scaledobject -n keda-ai-demo -o wide

# 查看 KEDA 操作日志
kubectl logs -n keda deploy/keda-operator -f | grep -E "Scale|scale"
```

## 预期行为

1. worker 初始副本数为 0
2. 创建任务后 RabbitMQ 队列出现积压
3. KEDA 检测到队列深度超过阈值，扩容 worker
4. worker 消费队列，任务状态从 `queued` 变为 `processing` 再变为 `completed`
5. 队列清空后，KEDA 冷却期结束，worker 缩回 0

KEDA 操作日志示例：

```text
scaleexecutor: Successfully updated ScaleTarget
  Original Replicas Count: 0, New Replicas Count: 1

scaleexecutor: Successfully set ScaleTarget replicas count to ScaledObject minReplicaCount
  Original Replicas Count: 4, New Replicas Count: 0
```

## 清理

```bash
kubectl delete namespace keda-ai-demo
```

## 本地测试

```bash
go test ./...
```
