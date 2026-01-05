package raft

import (
	"math/rand"
	"sync/atomic"
	"time"

	"raftimplementation/rpc"
)

// electionTimerLoop 选举计时器循环（增强随机性）
func (n *Node) electionTimerLoop() {
	defer n.wg.Done()

	for {
		// 每次重新计算随机超时时间
		rand.Seed(time.Now().UnixNano() + int64(n.id)*1000)
		n.electionTimeout = time.Duration(
			rand.Intn(n.config.ElectionTimeoutMax-n.config.ElectionTimeoutMin)+
				n.config.ElectionTimeoutMin) * time.Millisecond

		// 增加随机抖动（±50ms）
		jitter := time.Duration(rand.Intn(100)-50) * time.Millisecond
		timeout := n.electionTimeout + jitter
		if timeout < 0 {
			timeout = n.electionTimeout
		}

		n.electionTimerMu.Lock()
		n.electionTimer = time.NewTimer(timeout)
		n.electionTimerMu.Unlock()

		n.logger.Debug("设置选举超时", "timeout", timeout, "electionTimeout", n.electionTimeout)

		select {
		case <-n.ctx.Done():
			return
		case <-n.stopChan:
			return
		case <-n.electionTimer.C:
			// 如果当前不是Leader，可以发起选举
			if !n.IsLeader() {
				n.logger.Debug("选举计时器超时，发起选举")
				n.startElection()
			}
		case <-n.electionResetChan:
			// 收到心跳，重置计时器
			n.logger.Debug("收到心跳，重置选举计时器")
			continue
		}
	}
}

// startElection 开始选举
func (n *Node) startElection() {
	// 如果已经是Leader，不需要选举
	if n.getState() == Leader {
		n.logger.Debug("已经是Leader，跳过选举")
		return
	}

	n.becomeCandidate()

	n.logger.Info("开始选举，任期: %d", n.CurrentTerm())

	// 准备投票请求
	n.logMu.RLock()
	lastLogIndex := len(n.log) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = n.log[lastLogIndex].Term
	}
	n.logMu.RUnlock()

	args := &rpc.RequestVoteArgs{
		Term:         int(n.CurrentTerm()),
		CandidateID:  n.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	// 向所有其他节点发送投票请求
	votesSent := 0
	for i := 0; i < n.config.NodeCount; i++ {
		if i == n.id {
			continue
		}

		votesSent++
		go func(targetID int) {
			n.sendRequestVote(targetID, args)
		}(i)
	}

	n.logger.Info("向 %d 个节点发送投票请求", votesSent)

	// 设置选举超时，如果超时还没成为Leader，则重新选举
	go n.waitForElectionResult()
}

// sendRequestVote 发送投票请求
func (n *Node) sendRequestVote(targetID int, args *rpc.RequestVoteArgs) {
	// 检查是否正在停止
	select {
	case <-n.stopChan:
		return
	default:
	}

	client, err := n.getRPCClient(targetID)
	if err != nil {
		n.logger.Debug("获取RPC客户端失败: 目标节点=%d, 错误=%v", targetID, err)
		return
	}

	reply := &rpc.RequestVoteReply{}

	// 设置超时
	timeout := time.Duration(n.config.RPCTimeout) * time.Millisecond
	startTime := time.Now()

	err = client.Call("Raft.RequestVote", args, reply, timeout)

	elapsed := time.Since(startTime)

	if err != nil {
		n.logger.Debug("投票请求失败: 目标节点=%d, 耗时=%v, 错误=%v",
			targetID, elapsed, err)
		return
	}

	n.logger.Debug("收到投票响应: 目标节点=%d, 任期=%d, 授予投票=%v, 耗时=%v",
		targetID, reply.Term, reply.VoteGranted, elapsed)

	n.handleRequestVoteReply(targetID, reply)
}

// handleRequestVoteReply 处理投票响应
func (n *Node) handleRequestVoteReply(targetID int, reply *rpc.RequestVoteReply) {
	// 如果响应任期更大，转变为Follower
	if reply.Term > int(n.CurrentTerm()) {
		n.logger.Info("收到更高任期的投票响应: 目标节点=%d, 当前任期=%d, 响应任期=%d",
			targetID, n.CurrentTerm(), reply.Term)
		n.becomeFollower(int64(reply.Term))
		return
	}

	// 如果不是Candidate状态，忽略
	if n.getState() != Candidate {
		n.logger.Debug("当前不是Candidate状态，忽略投票响应: 状态=%s",
			stateToString(n.getState()))
		return
	}

	// 如果任期不匹配，忽略
	if reply.Term != int(n.CurrentTerm()) {
		n.logger.Debug("任期不匹配，忽略投票响应: 当前任期=%d, 响应任期=%d",
			n.CurrentTerm(), reply.Term)
		return
	}

	if reply.VoteGranted {
		votes := atomic.AddInt64(&n.votesReceived, 1)
		n.logger.Info("获得投票: 来自节点=%d, 当前票数=%d", targetID, votes)

		// 检查是否获得多数票
		majority := n.config.NodeCount/2 + 1
		if int(votes) >= majority {
			n.logger.Info("获得多数票! 当前票数=%d, 需要票数=%d", votes, majority)
			n.becomeLeader()
		}
	} else {
		n.logger.Debug("未获得投票: 来自节点=%d", targetID)
	}
}

// waitForElectionResult 等待选举结果
func (n *Node) waitForElectionResult() {
	timeout := time.Duration(n.config.ElectionTimeoutMax) * time.Millisecond
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	n.logger.Debug("等待选举结果，超时时间: %v", timeout)

	<-timer.C

	// 如果还是Candidate且不是Leader，转变为Follower
	if n.getState() == Candidate && !n.IsLeader() {
		n.logger.Info("选举超时，未成为Leader，转变为Follower")
		n.becomeFollower(n.CurrentTerm())
	} else if n.IsLeader() {
		n.logger.Debug("已成为Leader，忽略选举超时")
	} else {
		n.logger.Debug("选举超时，当前状态: %s", stateToString(n.getState()))
	}
}

// stopElectionTimer 停止选举定时器
func (n *Node) stopElectionTimer() {
	n.electionTimerMu.Lock()
	defer n.electionTimerMu.Unlock()

	if n.electionTimer != nil {
		n.electionTimer.Stop()
		n.electionTimer = nil
		n.logger.Debug("停止选举定时器")
	}
}
