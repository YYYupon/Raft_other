package raft

import (
	"encoding/json"
	"sync/atomic"
)

// getState 获取当前状态
func (n *Node) getState() NodeState {
	n.stateMu.RLock()
	defer n.stateMu.RUnlock()
	return n.state
}

// setState 设置状态
func (n *Node) setState(state NodeState) {
	n.stateMu.Lock()
	defer n.stateMu.Unlock()
	n.state = state
}

// becomeFollower 转变为Follower
func (n *Node) becomeFollower(term int64) {
	oldState := n.getState()
	if oldState == Follower {
		// 如果已经是Follower，只是更新任期
		if term > n.CurrentTerm() {
			atomic.StoreInt64(&n.currentTerm, term)
			n.votedFor = -1
			n.logger.Info("更新任期: %d -> %d", n.CurrentTerm(), term)
			n.savePersistentState()
		}
		return
	}

	n.logger.Info("转变为Follower (状态: %s -> Follower, 任期: %d)",
		stateToString(oldState), term)

	n.setState(Follower)
	atomic.StoreInt64(&n.currentTerm, term)
	n.votedFor = -1
	n.isLeader.Store(false)
	n.setLeaderID(-1)

	// 重置选举计时器
	select {
	case n.electionResetChan <- true:
	default:
	}

	// 持久化状态
	if n.config.EnablePersistence {
		n.savePersistentState()
	}
}

// becomeCandidate 转变为Candidate
func (n *Node) becomeCandidate() {
	oldState := n.getState()
	newTerm := atomic.AddInt64(&n.currentTerm, 1)

	n.logger.Info("转变为Candidate (状态: %s -> Candidate, 任期: %d)",
		stateToString(oldState), newTerm)

	n.setState(Candidate)
	n.votedFor = n.id

	// 重置投票计数
	atomic.StoreInt64(&n.votesReceived, 1)

	n.isLeader.Store(false)
	n.setLeaderID(-1)

	// 持久化状态
	if n.config.EnablePersistence {
		n.savePersistentState()
	}

	n.logger.Info("投票给自己, 节点: %d, 当前票数: 1", n.id)
}

// becomeLeader 转变为Leader
func (n *Node) becomeLeader() {
	oldState := n.getState()

	n.logger.Info("转变为Leader (状态: %s -> Leader, 任期: %d)",
		stateToString(oldState), n.CurrentTerm())

	n.setState(Leader)
	n.isLeader.Store(true)
	n.setLeaderID(n.id)

	// 停止选举定时器
	n.stopElectionTimer()

	// 初始化nextIndex和matchIndex
	n.replicateMu.Lock()
	n.logMu.RLock()
	lastLogIndex := len(n.log) - 1
	n.logMu.RUnlock()

	for i := 0; i < n.config.NodeCount; i++ {
		if i != n.id {
			n.nextIndex[i] = lastLogIndex + 1
			n.matchIndex[i] = -1
			n.logger.Debug("初始化复制状态: 节点=%d, nextIndex=%d", i, n.nextIndex[i])
		}
	}
	n.replicateMu.Unlock()

	// 立即发送心跳，宣告领导地位
	n.logger.Info("开始发送心跳，宣告领导地位")
	n.sendHeartbeat()
}

// setLeaderID 设置Leader ID
func (n *Node) setLeaderID(leaderID int) {
	n.leaderMu.Lock()
	defer n.leaderMu.Unlock()
	n.leaderID = leaderID
}

// getLeaderID 获取Leader ID
func (n *Node) getLeaderID() int {
	n.leaderMu.RLock()
	defer n.leaderMu.RUnlock()
	return n.leaderID
}

// 持久化状态管理
type PersistentState struct {
	CurrentTerm int64      `json:"currentTerm"`
	VotedFor    int        `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

// savePersistentState 保存持久化状态
func (n *Node) savePersistentState() {
	if !n.config.EnablePersistence {
		return
	}

	n.logMu.RLock()
	state := PersistentState{
		CurrentTerm: n.CurrentTerm(),
		VotedFor:    n.votedFor,
		Log:         make([]LogEntry, len(n.log)),
	}
	copy(state.Log, n.log)
	n.logMu.RUnlock()

	data, err := json.Marshal(state)
	if err != nil {
		n.logger.Error("序列化状态失败: %v", err)
		return
	}

	if err := n.storage.SaveState(data); err != nil {
		n.logger.Error("保存状态失败: %v", err)
	}
}

// recoverFromStorage 从存储恢复状态
func (n *Node) recoverFromStorage() error {
	if !n.config.EnablePersistence {
		return nil
	}

	data, err := n.storage.LoadState()
	if err != nil {
		return err
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}

	atomic.StoreInt64(&n.currentTerm, state.CurrentTerm)
	n.votedFor = state.VotedFor
	n.log = state.Log

	n.logger.Info("从存储恢复状态: 任期=%d, 投票给=%d, 日志长度=%d",
		state.CurrentTerm, state.VotedFor, len(state.Log))

	return nil
}

// persistState 持久化状态（用于停止时）
func (n *Node) persistState() error {
	if !n.config.EnablePersistence {
		return nil
	}

	n.savePersistentState()

	// 确保日志已持久化
	n.logMu.RLock()
	for i, entry := range n.log {
		if err := n.storage.AppendLog(entry, i); err != nil {
			n.logMu.RUnlock()
			return err
		}
	}
	n.logMu.RUnlock()

	return nil
}

// stateToString 将状态转换为字符串
func stateToString(state NodeState) string {
	switch state {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}
