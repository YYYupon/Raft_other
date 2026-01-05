package raft

import (
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"raftimplementation/rpc"
)

// heartbeatLoop 心跳循环
func (n *Node) heartbeatLoop() {
	defer n.wg.Done()

	ticker := time.NewTicker(time.Duration(n.config.HeartbeatInterval) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.stopChan:
			return
		case <-ticker.C:
			if n.IsLeader() {
				n.sendHeartbeat()
			}
		}
	}
}

// sendHeartbeat 发送心跳
func (n *Node) sendHeartbeat() {
	if !n.IsLeader() {
		return
	}

	// 向所有节点发送心跳
	for i := 0; i < n.config.NodeCount; i++ {
		if i == n.id {
			continue
		}

		go func(targetID int) {
			n.sendAppendEntries(targetID, true)
		}(i)
	}
}

// sendAppendEntries 发送追加条目请求
func (n *Node) sendAppendEntries(targetID int, isHeartbeat bool) {
	client, err := n.getRPCClient(targetID)
	if err != nil {
		n.logger.Debug("获取RPC客户端失败", "target", targetID, "error", err)
		return
	}

	// 准备参数
	args := &rpc.AppendEntriesArgs{
		Term:         int(n.CurrentTerm()),
		LeaderID:     n.id,
		PrevLogIndex: -1,
		PrevLogTerm:  0,
		Entries:      []string{},
		LeaderCommit: int(atomic.LoadInt64(&n.commitIndex)),
	}

	if !isHeartbeat {
		n.replicateMu.Lock()
		nextIdx := n.nextIndex[targetID]
		n.replicateMu.Unlock()

		n.logMu.RLock()
		logLength := len(n.log)

		// 确保nextIndex在合理范围内
		if nextIdx < 0 {
			nextIdx = 0
		}
		if nextIdx > logLength {
			nextIdx = logLength
		}

		// 设置前一条日志信息
		if nextIdx > 0 {
			args.PrevLogIndex = nextIdx - 1
			if args.PrevLogIndex < logLength && args.PrevLogIndex >= 0 {
				args.PrevLogTerm = n.log[args.PrevLogIndex].Term
			}
		}

		// 添加需要发送的条目
		if nextIdx < logLength {
			for i := nextIdx; i < logLength; i++ {
				args.Entries = append(args.Entries, n.log[i].Command)
			}
			n.logger.Debug("准备发送日志条目",
				"target", targetID,
				"nextIndex", nextIdx,
				"entriesCount", len(args.Entries))
		} else {
			n.logger.Debug("不需要发送新条目",
				"target", targetID,
				"nextIndex", nextIdx,
				"logLength", logLength)
		}
		n.logMu.RUnlock()
	}

	reply := &rpc.AppendEntriesReply{}
	err = client.Call("Raft.AppendEntries", args, reply, time.Duration(n.config.RPCTimeout)*time.Millisecond)

	if err != nil {
		n.logger.Debug("追加条目请求失败", "target", targetID, "error", err)
		return
	}

	n.handleAppendEntriesReply(targetID, reply, args)
}

// handleAppendEntriesReply 处理追加条目响应
func (n *Node) handleAppendEntriesReply(targetID int, reply *rpc.AppendEntriesReply, args *rpc.AppendEntriesArgs) {
	// 如果响应任期更大，转变为Follower
	if reply.Term > int(n.CurrentTerm()) {
		n.becomeFollower(int64(reply.Term))
		return
	}

	// 如果不是Leader，忽略
	if !n.IsLeader() {
		return
	}

	if reply.Success {
		// 更新nextIndex和matchIndex
		n.replicateMu.Lock()
		lastIndex := args.PrevLogIndex + len(args.Entries)
		if lastIndex+1 > n.nextIndex[targetID] {
			oldNextIndex := n.nextIndex[targetID]
			n.nextIndex[targetID] = lastIndex + 1
			n.matchIndex[targetID] = lastIndex
			n.logger.Debug("更新节点复制状态",
				"target", targetID,
				"oldNextIndex", oldNextIndex,
				"newNextIndex", n.nextIndex[targetID],
				"matchIndex", n.matchIndex[targetID])
		}
		n.replicateMu.Unlock()

		// 更新提交索引
		n.updateCommitIndex()
	} else {
		// 递减nextIndex并重试
		n.replicateMu.Lock()
		if n.nextIndex[targetID] > 0 {
			oldNextIndex := n.nextIndex[targetID]
			n.nextIndex[targetID]--
			n.logger.Debug("递减节点nextIndex",
				"target", targetID,
				"old", oldNextIndex,
				"new", n.nextIndex[targetID])
		}
		n.replicateMu.Unlock()

		// 稍后重试
		time.Sleep(50 * time.Millisecond)
		if n.IsLeader() {
			n.sendAppendEntries(targetID, false)
		}
	}
}

// updateCommitIndex 更新提交索引
func (n *Node) updateCommitIndex() {
	if !n.IsLeader() {
		return
	}

	n.replicateMu.Lock()
	matchIndices := make([]int, 0, len(n.matchIndex))
	for _, idx := range n.matchIndex {
		matchIndices = append(matchIndices, idx)
	}
	n.replicateMu.Unlock()

	// 计算中位数
	if len(matchIndices) > 0 {
		sort.Ints(matchIndices)

		majority := n.config.NodeCount/2 + 1
		if len(matchIndices) >= majority {
			newCommitIndex := matchIndices[majority-1]

			n.logMu.RLock()
			if newCommitIndex >= 0 &&
				newCommitIndex > int(atomic.LoadInt64(&n.commitIndex)) &&
				newCommitIndex < len(n.log) &&
				n.log[newCommitIndex].Term == int(n.CurrentTerm()) {

				oldCommitIndex := atomic.LoadInt64(&n.commitIndex)
				atomic.StoreInt64(&n.commitIndex, int64(newCommitIndex))
				n.logger.Info("Leader更新提交索引: %d -> %d", oldCommitIndex, newCommitIndex)
				n.applyCond.Signal()
			}
			n.logMu.RUnlock()
		}
	}
}

// Propose 提交新命令
func (n *Node) Propose(command string) error {
	if !n.IsLeader() {
		return fmt.Errorf("节点 %d 不是Leader", n.id)
	}

	n.logMu.Lock()
	entry := LogEntry{
		Term:    int(n.CurrentTerm()),
		Index:   len(n.log),
		Command: command,
	}
	n.log = append(n.log, entry)
	logLength := len(n.log)
	n.logMu.Unlock()

	// 持久化日志
	if n.config.EnablePersistence {
		if err := n.storage.AppendLog(entry, entry.Index); err != nil {
			return fmt.Errorf("持久化日志失败: %v", err)
		}
	}

	n.logger.Info("提交新命令: command=%s, index=%d, 当前日志长度=%d",
		command, entry.Index, logLength)

	// 复制到其他节点
	go n.replicateLog(entry)

	return nil
}

// replicateLog 复制日志到其他节点
func (n *Node) replicateLog(entry LogEntry) {
	for i := 0; i < n.config.NodeCount; i++ {
		if i == n.id {
			continue
		}

		go func(targetID int) {
			n.sendAppendEntries(targetID, false)
		}(i)
	}
}
