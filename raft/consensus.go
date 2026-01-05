package raft

import (
	"raftimplementation/rpc"
	"sync/atomic"
)

// RequestVote 处理投票请求
func (n *Node) RequestVote(args *rpc.RequestVoteArgs, reply *rpc.RequestVoteReply) error {
	n.logger.Info("收到投票请求: 候选人=%d, 任期=%d, 最后日志索引=%d, 最后日志任期=%d",
		args.CandidateID, args.Term, args.LastLogIndex, args.LastLogTerm)

	// 重置选举计时器
	select {
	case n.electionResetChan <- true:
		n.logger.Debug("重置选举定时器")
	default:
	}

	currentTerm := n.CurrentTerm()

	// 任期小于当前任期，拒绝
	if args.Term < int(currentTerm) {
		reply.Term = int(currentTerm)
		reply.VoteGranted = false
		n.logger.Info("拒绝投票: 请求任期=%d < 当前任期=%d", args.Term, currentTerm)
		return nil
	}

	// 任期更大，转变为Follower
	if args.Term > int(currentTerm) {
		n.logger.Info("请求任期更高: %d > %d，转变为Follower", args.Term, currentTerm)
		n.becomeFollower(int64(args.Term))
		currentTerm = n.CurrentTerm()
	}

	// 检查是否可以投票
	canVote := (n.votedFor == -1 || n.votedFor == args.CandidateID)

	n.logMu.RLock()
	lastLogIndex := len(n.log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = n.log[lastLogIndex].Term
	}
	n.logMu.RUnlock()

	logOk := (args.LastLogTerm > lastLogTerm) ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if canVote && logOk {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.logger.Info("投票给候选人: 候选人=%d, 任期=%d", args.CandidateID, args.Term)

		// 持久化投票
		if n.config.EnablePersistence {
			n.savePersistentState()
		}
	} else {
		reply.VoteGranted = false
		n.logger.Info("拒绝投票: canVote=%v, logOk=%v, votedFor=%d",
			canVote, logOk, n.votedFor)
	}

	reply.Term = int(currentTerm)
	n.logger.Debug("返回投票响应: 任期=%d, 授予投票=%v", reply.Term, reply.VoteGranted)
	return nil
}

// AppendEntries 处理追加条目请求
// AppendEntries 处理追加条目请求
func (n *Node) AppendEntries(args *rpc.AppendEntriesArgs, reply *rpc.AppendEntriesReply) error {
	isHeartbeat := len(args.Entries) == 0
	if isHeartbeat {
		n.logger.Debug("收到心跳: Leader=%d, 任期=%d, Leader提交索引=%d",
			args.LeaderID, args.Term, args.LeaderCommit)
	} else {
		n.logger.Info("收到日志条目: Leader=%d, 任期=%d, 前一条日志索引=%d, 条目数=%d",
			args.LeaderID, args.Term, args.PrevLogIndex, len(args.Entries))
	}

	// 重置选举计时器
	select {
	case n.electionResetChan <- true:
		n.logger.Debug("重置选举定时器")
	default:
	}

	currentTerm := n.CurrentTerm()

	// 任期小于当前任期，拒绝
	if args.Term < int(currentTerm) {
		reply.Term = int(currentTerm)
		reply.Success = false
		n.logger.Info("拒绝追加条目: 请求任期=%d < 当前任期=%d", args.Term, currentTerm)
		return nil
	}

	// 任期更大或相等，转变为Follower
	if args.Term >= int(currentTerm) {
		if args.Term > int(currentTerm) {
			n.logger.Info("Leader任期更高: %d > %d，转变为Follower", args.Term, currentTerm)
		}
		n.becomeFollower(int64(args.Term))
		n.setLeaderID(args.LeaderID)
		currentTerm = n.CurrentTerm()
		n.logger.Info("设置Leader: 节点=%d", args.LeaderID)
	}

	// 检查日志一致性
	n.logMu.Lock()
	defer n.logMu.Unlock()

	logLength := len(n.log)

	// 检查前一条日志
	if args.PrevLogIndex >= 0 {
		// 前一条日志索引超出范围
		if args.PrevLogIndex >= logLength {
			reply.Term = int(currentTerm)
			reply.Success = false
			n.logger.Info("日志太短: 前一条日志索引=%d, 当前日志长度=%d",
				args.PrevLogIndex, logLength)
			return nil
		}

		// 前一条日志任期不匹配
		if logLength > 0 && args.PrevLogIndex < logLength {
			if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
				reply.Term = int(currentTerm)
				reply.Success = false
				n.logger.Info("日志不匹配: 索引=%d, 本地任期=%d, 请求任期=%d",
					args.PrevLogIndex, n.log[args.PrevLogIndex].Term, args.PrevLogTerm)
				return nil
			}
		}
	}

	// 追加新条目
	if len(args.Entries) > 0 {
		n.logger.Debug("开始追加新条目", "entriesCount", len(args.Entries))

		// 找到第一个冲突的位置
		conflictIndex := -1
		startIndex := args.PrevLogIndex + 1

		for i := 0; i < len(args.Entries); i++ {
			index := startIndex + i

			// 如果索引超出当前日志长度，停止检查
			if index >= logLength {
				break
			}

			// 检查是否存在冲突（比较命令的任期，而不是PrevLogTerm）
			if i == 0 && args.PrevLogIndex >= 0 && args.PrevLogIndex < logLength {
				// 第一条日志需要检查前一条日志的任期
				if n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
					conflictIndex = args.PrevLogIndex
					break
				}
			}

			// 检查后续日志条目
			if index < logLength && n.log[index].Term != args.Term {
				conflictIndex = index
				break
			}
		}

		// 如果有冲突，删除冲突点及之后的所有日志
		if conflictIndex >= 0 {
			// 安全地删除日志
			if conflictIndex < len(n.log) {
				deletedCount := len(n.log) - conflictIndex
				n.log = n.log[:conflictIndex]
				n.logger.Info("发现日志冲突: 索引=%d, 删除 %d 条日志，新长度=%d",
					conflictIndex, deletedCount, len(n.log))

				// 如果删除后日志为空，重置提交索引和最后应用索引
				if len(n.log) == 0 {
					atomic.StoreInt64(&n.commitIndex, -1)
					atomic.StoreInt64(&n.lastApplied, -1)
					n.logger.Warn("日志被清空，重置状态")

					// 同时重置votedFor，允许重新投票
					n.votedFor = -1
				}
			}
		}

		// 追加新条目
		entriesAdded := 0
		appendStartIndex := args.PrevLogIndex + 1
		if conflictIndex >= 0 {
			appendStartIndex = conflictIndex
		}

		for i := 0; i < len(args.Entries); i++ {
			idx := appendStartIndex + i
			entry := LogEntry{
				Term:    args.Term,
				Index:   idx,
				Command: args.Entries[i],
			}

			if idx < len(n.log) {
				// 替换现有条目
				n.log[idx] = entry
				entriesAdded++
			} else {
				// 追加新条目
				n.log = append(n.log, entry)
				entriesAdded++
			}

			// 持久化日志
			if n.config.EnablePersistence {
				if err := n.storage.AppendLog(entry, idx); err != nil {
					n.logger.Error("持久化日志失败: 索引=%d, 错误=%v", idx, err)
				}
			}
		}

		if entriesAdded > 0 {
			n.logger.Info("追加 %d 条新日志，当前日志长度=%d", entriesAdded, len(n.log))
		}
	}

	// 更新提交索引（在锁内进行，避免并发问题）
	if args.LeaderCommit > int(atomic.LoadInt64(&n.commitIndex)) {
		newCommitIndex := args.LeaderCommit
		if newCommitIndex >= len(n.log) {
			newCommitIndex = len(n.log) - 1
		}

		// 确保新提交索引不为负数
		if newCommitIndex < 0 {
			newCommitIndex = -1
		}

		if newCommitIndex > int(atomic.LoadInt64(&n.commitIndex)) {
			oldCommitIndex := atomic.LoadInt64(&n.commitIndex)
			atomic.StoreInt64(&n.commitIndex, int64(newCommitIndex))
			n.logger.Info("更新提交索引: %d -> %d", oldCommitIndex, newCommitIndex)
			n.applyCond.Broadcast()
		}
	}

	reply.Term = int(currentTerm)
	reply.Success = true

	if isHeartbeat {
		n.logger.Debug("心跳响应: 成功, 任期=%d", reply.Term)
	} else {
		n.logger.Debug("日志追加响应: 成功, 任期=%d", reply.Term)
	}

	return nil
}
