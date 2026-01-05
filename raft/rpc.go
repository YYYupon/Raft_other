package raft

import (
	"fmt"
	"sync/atomic"
	"time"

	"raftimplementation/rpc"
)

// getRPCClient 获取RPC客户端
func (n *Node) getRPCClient(nodeID int) (*rpc.RPCClient, error) {
	if nodeID == n.id {
		return nil, fmt.Errorf("不能连接到自身")
	}

	n.clientsMu.Lock()
	defer n.clientsMu.Unlock()

	// 检查现有客户端
	if client, exists := n.rpcClients[nodeID]; exists && client.IsConnected() {
		return client, nil
	}

	// 创建新客户端
	address := n.config.GetNodeAddress(nodeID)
	client, err := rpc.NewRPCClient(address)
	if err != nil {
		return nil, err
	}

	n.rpcClients[nodeID] = client
	return client, nil
}

// closeAllClients 关闭所有RPC客户端
func (n *Node) closeAllClients() {
	n.clientsMu.Lock()
	defer n.clientsMu.Unlock()

	for id, client := range n.rpcClients {
		if client != nil {
			client.Close()
		}
		delete(n.rpcClients, id)
	}
}

// applyCommittedEntries 应用已提交的条目（修复版本）
func (n *Node) applyCommittedEntries() {
	defer n.wg.Done()

	n.logger.Info("启动状态机应用器")

	for {
		select {
		case <-n.ctx.Done():
			n.logger.Debug("状态机应用器停止: context done")
			return
		case <-n.stopChan:
			n.logger.Debug("状态机应用器停止: stopChan closed")
			return
		default:
			n.applyMu.Lock()

			// 安全地获取提交索引和最后应用索引
			commitIndex := atomic.LoadInt64(&n.commitIndex)
			lastApplied := atomic.LoadInt64(&n.lastApplied)

			// 如果没有需要应用的条目，等待
			if lastApplied >= commitIndex {
				n.applyMu.Unlock()
				n.applyCond.L.Lock()
				n.applyCond.Wait()
				n.applyCond.L.Unlock()
				continue
			}

			n.logger.Debug("开始应用已提交的条目",
				"lastApplied", lastApplied,
				"commitIndex", commitIndex)

			// 应用所有已提交但未应用的条目
			for lastApplied < commitIndex {
				// 递增最后应用索引
				atomic.AddInt64(&n.lastApplied, 1)
				newLastApplied := atomic.LoadInt64(&n.lastApplied)
				index := newLastApplied

				n.logMu.RLock()
				logLength := int64(len(n.log))

				// 安全检查：确保索引在有效范围内
				if index < 0 || index >= logLength {
					n.logMu.RUnlock()
					n.logger.Error("索引越界",
						"index", index,
						"logLength", logLength,
						"commitIndex", commitIndex,
						"lastApplied", lastApplied)

					// 如果索引无效，调整最后应用索引
					if logLength > 0 {
						atomic.StoreInt64(&n.lastApplied, logLength-1)
					} else {
						atomic.StoreInt64(&n.lastApplied, -1)
					}

					// 跳过这个无效的索引
					break
				}

				// 获取日志条目
				entry := n.log[index]
				n.logMu.RUnlock()

				// 应用到状态机
				result, err := n.stateMachine.Apply(entry.Command)
				if err != nil {
					n.logger.Error("应用命令失败",
						"command", entry.Command,
						"error", err,
						"index", index)

					// 记录错误，但继续执行后续命令
					// 注意：在实际生产系统中，可能需要更复杂的错误处理
				} else {
					// 只有成功时才记录信息级别日志，避免日志过多
					if index%50 == 0 { // 每50条记录一次
						n.logger.Info("应用命令成功",
							"command", entry.Command,
							"result", result,
							"index", index,
							"currentValue", n.stateMachine.GetValue())
					} else {
						n.logger.Debug("应用命令成功",
							"command", entry.Command,
							"result", result,
							"index", index,
							"currentValue", n.stateMachine.GetValue())
					}
				}

				// 更新循环变量
				lastApplied = newLastApplied
			}

			n.applyMu.Unlock()

			// 短暂休眠，避免CPU过度使用
			time.Sleep(10 * time.Millisecond)
		}
	}
}
